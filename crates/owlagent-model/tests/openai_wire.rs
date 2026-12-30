use crate::common::recovery::{FallbackScenario, FreshPlan, GenerationProjector, RepairScenario};
mod common;

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use bytes::Bytes;
use futures_util::StreamExt;
use owlagent_core::{
    Annotations, BytesValue, CallArguments, CallDisposition, CallKey, Content, ErrorKind, InputId,
    InputKey, InputSource, InstructionSource, MediaSource, Message, ModelRequest, ModelResponse,
    ProviderOrigin, ReasoningTextKind, RequestPart, ResponseId, ResponsePart, ResponseStatus,
    ThreadId, ToolCallPart, ToolReturnPart,
};
use owlagent_model::{
    BudgetDisposition, CancellationToken, DispatchDisposition, DispatchError, DispatchEvidence,
    FallbackPolicy, FinishReason, GenerationBinding, HeaderPolicy, InstructionOverlay, MediaTarget,
    Model, ModelCapabilities, ModelProfile, ModelRoute, ModelStreamEvent, NewGenerationReason,
    OutputRequirement, PartTarget, PrimaryFailureCause, PrimaryFailureKind as FailureKind,
    ProjectionOptions, ReasoningMode, RecoveryPolicy, RecoveryProposal, Rejection,
    ReplayRequirements, RequestSettings, StreamDisposition, Support, ToolDefinition,
    TransientInstruction, Transport,
    adapters::{
        CallbackAuth, EndpointPolicy, ScopedHeaders, StaticApiKey, TransportLimits,
        openai::{
            ChatCompletionsOptions, ModelAffinity, OpenAiChatCompletions, OpenAiResponses,
            ResponsesOptions, ResponsesTransport,
        },
    },
    testing::{ScriptedModel, Turn},
};
use serde_json::{Value, json};
use tokio::sync::oneshot;

use common::{
    Admission, BudgetLog, history, options, request, request_with,
    wire::{Action, Observed, Segment, Wire, sse, ws},
};

fn profile(name: &str) -> ModelProfile {
    ModelProfile {
        route: ModelRoute {
            model_id: name.into(),
            scope: format!("scope-{name}"),
            dialect: "openai".into(),
            origin: ProviderOrigin {
                adapter: "openai".into(),
                api_family: "responses".into(),
                endpoint_or_deployment: format!("bound-{name}"),
                account: Some("scope-account".into()),
                model: None,
                session: Some("session".into()),
            },
        },
        capabilities: ModelCapabilities {
            http: Support::Yes,
            websocket: Support::Yes,
            function_tools: Support::Yes,
            parallel_tools: Support::Yes,
            predecessor: Support::Yes,
            conversation: Support::Yes,
            reasoning_replay: Support::Yes,
            prompt_cache_key: Support::Yes,
            output_tool: Support::Yes,
            forced_output_choice: Support::Yes,
            native_tools: Support::Yes,
            native_tool_kinds: Some(BTreeSet::from([
                "web_search".into(),
                "file_search".into(),
                "code_interpreter".into(),
            ])),
            instruction_roles: Some(BTreeSet::from(["system".into(), "developer".into()])),
            native_json_object: Support::Yes,
            native_json_schema: Support::Yes,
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
fn auth() -> Arc<StaticApiKey> {
    Arc::new(StaticApiKey::new("scoped-test-key").unwrap())
}
fn responses(wire: &Wire, name: &str, options: ResponsesOptions) -> OpenAiResponses {
    OpenAiResponses::bind(
        profile(name),
        &wire.http("/gateway/responses"),
        options,
        &policy(),
        TransportLimits::default(),
        auth(),
    )
    .unwrap()
}
fn both(wire: &Wire) -> ResponsesOptions {
    ResponsesOptions {
        websocket_url: Some(wire.ws("/gateway/responses")),
        transport: ResponsesTransport::PreferWsAllowHttp,
        ..ResponsesOptions::default()
    }
}

fn created() -> Value {
    json!({"type":"response.created","response":{"id":"resp_1","model":"served","status":"in_progress","output":[]}})
}
fn completed() -> Value {
    json!({"type":"response.completed","response":{"id":"resp_1","status":"completed","output":[],"service_tier":"fast","usage":{"input_tokens":10,"output_tokens":3,"input_tokens_details":{"cached_tokens":0},"output_tokens_details":{"reasoning_tokens":2}}}})
}
fn simple() -> Action {
    Action::sse(vec![sse(&created()), sse(&completed())])
}

fn http_requests(wire: &Wire) -> Vec<common::wire::HttpRequest> {
    wire.traffic()
        .into_iter()
        .filter_map(|event| match event {
            Observed::Http(request) => Some(request),
            Observed::Create(_) => None,
        })
        .collect()
}

#[tokio::test]
async fn direct_controls_require_the_actual_bound_openai_target() {
    let wire = Wire::new([]).await;
    let mut direct_profile = profile("gpt-6.2-astra");
    let endpoint = "https://api.openai.com/v1/responses";
    direct_profile.route.origin.endpoint_or_deployment = endpoint.into();
    direct_profile.capabilities.reasoning_mode_control = Support::Yes;
    let responses = OpenAiResponses::bind(
        direct_profile.clone(),
        &wire.http("/v1/responses"),
        ResponsesOptions {
            websocket_url: Some(wire.ws("/v1/responses")),
            ..ResponsesOptions::default()
        },
        &policy(),
        TransportLimits::default(),
        auth(),
    )
    .unwrap();
    let ws_only = OpenAiResponses::bind(
        direct_profile.clone(),
        endpoint,
        ResponsesOptions {
            websocket_url: Some(wire.ws("/v1/responses")),
            ..ResponsesOptions::default()
        },
        &policy(),
        TransportLimits::default(),
        auth(),
    )
    .unwrap();
    direct_profile.route.origin.api_family = "chat".into();
    direct_profile.route.origin.endpoint_or_deployment =
        "https://api.openai.com/v1/chat/completions".into();
    let chat = OpenAiChatCompletions::bind(
        direct_profile,
        &wire.http("/v1/chat/completions"),
        ChatCompletionsOptions::default(),
        &policy(),
        TransportLimits::default(),
        auth(),
    )
    .unwrap();
    let cases: [(&dyn Model, _, _, _, _); 4] = [
        (
            &responses,
            Transport::Http,
            Some(ReasoningMode::Pro),
            None,
            "unsupported_reasoning_mode",
        ),
        (
            &responses,
            Transport::Http,
            None,
            Some("ultrafast"),
            "unsupported_service_tier",
        ),
        (
            &ws_only,
            Transport::WebSocket,
            Some(ReasoningMode::Standard),
            None,
            "unsupported_reasoning_mode",
        ),
        (
            &chat,
            Transport::Http,
            None,
            Some("priority"),
            "unsupported_service_tier",
        ),
    ];
    for (model, transport, mode, tier, code) in cases {
        let mut opts = options();
        opts.settings.transport = Some(transport);
        opts.settings.reasoning_mode = mode;
        opts.settings.service_tier = tier.map(str::to_owned);
        let error = model
            .stream(
                request_with(model.profile(), 0, &history(), opts),
                &Admission::default(),
                CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert_eq!(error.failure.code, code);
        assert_eq!(
            error.evidence.unwrap().dispatch,
            DispatchEvidence::NotDispatched
        );
    }
    assert_eq!(wire.accepts(), 0);
}

#[tokio::test]
async fn bounded_sse_parses_bom_crlf_utf8_multiline_and_terminal_metadata() {
    let text = json!({"id":"m","type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":"naïve 🦉","annotations":[]}]});
    let end = json!({"type":"response.completed","response":{"id":"resp_1","status":"completed","service_tier":"fast","usage":{"input_tokens":12,"output_tokens":7,"input_tokens_details":{"cached_tokens":5},"output_tokens_details":{"reasoning_tokens":3,"audio_tokens":0}},"output":[text]}});
    let mut bytes = format!("\u{feff}: trivia\r\n\r\nevent: response.created\r\ndata: {{\"type\":\"response.created\",\r\ndata: \"response\":{{\"id\":\"resp_1\"}}}}\r\n\r\n: a second frame\r\rdata: {end}\n\n").into_bytes();
    let tail = bytes.split_off(bytes.iter().position(|&byte| byte == 0xf0).unwrap() + 2);
    let chunks = bytes
        .chunks(3)
        .map(|bytes| Segment::Data(bytes.to_vec()))
        .chain([Segment::Data(tail)])
        .collect();
    let wire = Wire::new([Action::sse(chunks)]).await;
    let model = responses(&wire, "requested", ResponsesOptions::default());
    let outcome = model
        .stream(
            request(model.profile(), 1),
            &Admission::default(),
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .collect()
        .await;
    let StreamDisposition::Completed(candidate) = outcome.disposition else {
        panic!("{outcome:?}")
    };
    assert_eq!(
        candidate.parts,
        [ResponsePart::Content(Content::Text("naïve 🦉".into()))]
    );
    assert_eq!(candidate.metadata.service_tier().unwrap(), "fast");
    assert_eq!(outcome.evidence.service_tier().unwrap(), "fast");
    assert_eq!(candidate.usage.counts.input_tokens, Some(12));
    assert_eq!(candidate.usage.counts.cache_read_tokens, Some(5));
    assert_eq!(candidate.usage.counts.output_tokens, Some(7));
    assert_eq!(
        candidate.usage.counts.output_modalities.audio_tokens,
        Some(0)
    );
}

#[tokio::test]
async fn bounded_sse_reports_distinct_limits_and_incomplete_eof() {
    for (limits, tail, code) in [
        (
            TransportLimits {
                line_bytes: 120,
                ..TransportLimits::default()
            },
            format!("data: {}\n\n", "x".repeat(130)),
            "provider_line_limit",
        ),
        (
            TransportLimits {
                event_bytes: 125,
                ..TransportLimits::default()
            },
            "data: 1234567890\n".repeat(9),
            "provider_event_limit",
        ),
        (
            TransportLimits {
                total_bytes: 160,
                ..TransportLimits::default()
            },
            ": heartbeat\n\n".repeat(10),
            "provider_response_limit",
        ),
        (
            TransportLimits::default(),
            "data: {\"unterminated\":true}".into(),
            "provider_incomplete_sse_frame",
        ),
        (
            TransportLimits::default(),
            String::new(),
            "missing_terminal_frame",
        ),
    ] {
        let wire = Wire::new([Action::sse(vec![
            sse(&created()),
            Segment::Data(tail.into_bytes()),
        ])])
        .await;
        let model = OpenAiResponses::bind(
            profile("requested"),
            &wire.http("/responses"),
            ResponsesOptions::default(),
            &policy(),
            limits,
            auth(),
        )
        .unwrap();
        let result = model
            .stream(
                request(model.profile(), 1),
                &Admission::default(),
                CancellationToken::new(),
            )
            .await
            .unwrap()
            .collect()
            .await;
        let StreamDisposition::Interrupted { failure, .. } = result.disposition else {
            panic!("{result:?}")
        };
        assert_eq!(failure.code, code);
    }
}

#[tokio::test]
async fn first_wire_frame_usage_is_recorded_before_stream_exposure_or_cancel() {
    let mut frame = completed();
    frame["response"]["output"] = json!([{"id":"msg","type":"message","status":"completed","content":[{"type":"output_text","text":"already arrived"}]}]);
    let wire = Wire::new([Action::sse(vec![sse(&frame)])]).await;
    let model = responses(&wire, "requested", ResponsesOptions::default());
    let admission = Admission::default();
    let cancel = CancellationToken::new();
    let stream = model
        .stream(request(model.profile(), 1), &admission, cancel.clone())
        .await
        .unwrap();
    assert_eq!(stream.metadata().service_tier().unwrap(), "fast");
    cancel.cancel();
    drop(stream);
    let log = admission.log();
    let [BudgetLog::Abandoned(pending)] = log.as_slice() else {
        panic!("{log:?}");
    };
    assert_eq!(pending.evidence.usage.usage.counts.input_tokens, Some(10));
    assert!(matches!(
        pending.disposition,
        BudgetDisposition::Reconcile(_)
    ));
}

#[tokio::test]
async fn later_frame_usage_is_recorded_before_content_can_trigger_cancel() {
    let mut terminal = completed();
    terminal["response"]["output"] = json!([{"id":"msg","type":"message","status":"completed","content":[{"type":"output_text","text":"arrived with usage"}]}]);
    let wire = Wire::new([Action::sse(vec![sse(&created()), sse(&terminal)])]).await;
    let model = responses(&wire, "requested", ResponsesOptions::default());
    let admission = Admission::default();
    let cancel = CancellationToken::new();
    let mut stream = model
        .stream(request(model.profile(), 1), &admission, cancel.clone())
        .await
        .unwrap();
    loop {
        match stream.next().await {
            Some(ModelStreamEvent::Metadata { .. }) => {}
            Some(ModelStreamEvent::PartStart { .. }) => {
                cancel.cancel();
                break;
            }
            other => panic!("unexpected event before content: {other:?}"),
        }
    }
    drop(stream);
    let log = admission.log();
    let [BudgetLog::Abandoned(pending)] = log.as_slice() else {
        panic!("{log:?}");
    };
    assert_eq!(pending.evidence.usage.usage.counts.input_tokens, Some(10));
    assert!(matches!(
        pending.disposition,
        BudgetDisposition::Reconcile(_)
    ));
}

#[tokio::test]
async fn cancellation_after_post_before_ack_is_not_replayable() {
    let (_release, paused) = oneshot::channel();
    let wire = Wire::new([Action::sse(vec![Segment::Pause(paused)])]).await;
    let model = responses(&wire, "requested", ResponsesOptions::default());
    let admission = Admission::default();
    let cancel = CancellationToken::new();
    let mut opening = model.stream(request(model.profile(), 1), &admission, cancel.clone());
    tokio::select! { result = &mut opening => panic!("{result:?}"), () = wire.wait_for(1) => () }
    cancel.cancel();
    let error = opening.await.unwrap_err();
    assert_eq!(error.evidence.unwrap().dispatch, DispatchEvidence::Possible);
    assert!(error.reuse.is_none());
    assert!(
        matches!(admission.log().as_slice(),[BudgetLog::Finished(_,disposition)] if matches!(**disposition,BudgetDisposition::Reconcile(_)))
    );
}

#[tokio::test]
async fn endpoint_ceiling_and_redirect_never_disclose_to_other_ports() {
    let other = Wire::new([]).await;
    let wire = Wire::new([Action::Http {
        status: 307,
        headers: vec![("location".into(), other.http("/receive"))],
        chunks: vec![],
    }])
    .await;
    let bind = |url: &str, hosts: Option<Vec<String>>| {
        OpenAiResponses::bind(
            profile("requested"),
            url,
            ResponsesOptions::default(),
            &EndpointPolicy {
                allowed_hosts: hosts,
                ..policy()
            },
            TransportLimits::default(),
            auth(),
        )
    };
    for (url, host, allowed) in [
        (
            "https://ExAmPlE.COM:443/gateway/responses",
            "example.com",
            true,
        ),
        (
            "https://example.com:8443/gateway/responses",
            "EXAMPLE.COM",
            false,
        ),
        (
            "https://example.com:8443/gateway/responses",
            "EXAMPLE.COM:8443",
            true,
        ),
        ("https://example.com/gateway/responses", "ample.com", false),
        ("http://[::1]:8000/gateway/responses", "[::1]:8000", true),
        ("http://[::1]:8000/gateway/responses", "[::1]", false),
        ("http://example.com/gateway/responses", "example.com", false),
        (
            "https://user:secret@example.com/gateway/responses",
            "example.com",
            false,
        ),
        (
            "https://@example.com/gateway/responses",
            "example.com",
            false,
        ),
        (
            "https://example.com/gateway/../responses",
            "example.com",
            false,
        ),
        (
            "https://example.com/gateway/%2fresponses",
            "example.com",
            false,
        ),
    ] {
        assert_eq!(
            bind(url, Some(vec![host.into()])).is_ok(),
            allowed,
            "{url} {host}"
        );
    }
    let url = wire.http("/gateway/responses");
    assert!(bind(&url, Some(vec!["127.0.0.1".into()])).is_err());
    assert!(bind(&url, Some(vec![])).is_err());
    let model = bind(&url, Some(vec![format!("127.0.0.1:{}", wire.port())])).unwrap();
    let error = model
        .stream(
            request(model.profile(), 1),
            &Admission::default(),
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(error.failure.code, "provider_redirect_denied");
    assert_eq!(other.accepts(), 0);
    let sent = http_requests(&wire);
    assert_eq!(sent[0].line, "POST /gateway/responses HTTP/1.1");
    assert_eq!(sent[0].headers["authorization"], ["Bearer scoped-test-key"]);
}

fn tool(name: &str) -> ToolDefinition {
    ToolDefinition::Function {
        name: name.into(),
        input_schema: json!({"type":"object"}),
        description: None,
        strict: owlagent_model::Strictness::Auto,
        defer_loading: false,
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one transcript compares all parts and evidence across both transports"
)]
async fn responses_http_and_websocket_share_call_reasoning_and_native_semantics() {
    let call = json!({"type":"function_call","id":"item_function","call_id":"call_portable","name":"answer","arguments":"{invalid","status":"completed"});
    let reason = json!({"type":"reasoning","id":"rs_1","summary":[{"type":"summary_text","text":"summary"}],"encrypted_content":"secret-encrypted"});
    let native = json!({"type":"web_search_call","id":"ws_1","status":"completed","action":{"type":"search","query":"rust"}});
    let mut end = completed();
    end["response"]["output"] = json!([call, reason, native]);
    let frames = [
        created(),
        json!({"type":"response.output_item.added","output_index":0,"item":{"type":"function_call","id":"item_function","call_id":"call_portable","name":"answer","arguments":"","status":"in_progress"}}),
        json!({"type":"response.function_call_arguments.delta","output_index":0,"item_id":"item_function","delta":"{invalid"}),
        json!({"type":"response.output_item.done","output_index":0,"item":call}),
        json!({"type":"response.output_item.added","output_index":1,"item":{"type":"reasoning","id":"rs_1","summary":[]}}),
        json!({"type":"response.reasoning_summary_text.delta","output_index":1,"item_id":"rs_1","summary_index":0,"delta":"summary"}),
        json!({"type":"response.output_item.done","output_index":1,"item":reason}),
        json!({"type":"response.output_item.added","output_index":2,"item":{"type":"web_search_call","id":"ws_1","status":"in_progress"}}),
        end,
    ];
    let wire = Wire::new([
        Action::sse(frames.iter().map(sse).collect()),
        Action::websocket(vec![frames.iter().map(ws).collect()]),
    ])
    .await;
    for bad in ["bad header", "Authorization"] {
        assert_eq!(
            OpenAiResponses::bind(
                profile("requested"),
                &wire.http("/gateway/responses"),
                ResponsesOptions {
                    affinity_header: Some(bad.into()),
                    ..ResponsesOptions::default()
                },
                &policy(),
                TransportLimits::default(),
                Arc::new(StaticApiKey::new("fixture-key").unwrap()),
            )
            .err()
            .unwrap()
            .code,
            "invalid_responses_options"
        );
    }
    let model = responses(
        &wire,
        "requested",
        ResponsesOptions {
            websocket_url: Some(wire.ws("/gateway/responses")),
            prompt_cache_key: owlagent_model::adapters::openai::PromptCacheKeyPolicy::Auto,
            affinity_header: Some("x-bound-affinity".into()),
            ..ResponsesOptions::default()
        },
    );
    let admission = Admission::default();
    let mut history = history();
    history.scope.thread_id = ThreadId::new("thread-ä");
    let affinity = ModelAffinity::from_thread(&history.scope.thread_id).to_string();
    assert_eq!(affinity, "0a71e0a0-8627-5dad-8adb-71f80a0941d3");
    let mut outputs = Vec::new();
    for transport in [Transport::Http, Transport::WebSocket] {
        let req = request_with(
            model.profile(),
            1,
            &history,
            ProjectionOptions {
                settings: RequestSettings {
                    transport: Some(transport),
                    ..RequestSettings::default()
                },
                output: OutputRequirement::OutputTool {
                    declarations: vec![tool("answer")],
                    forced_choice: Some("answer".into()),
                },
                ..options()
            },
        );
        let mut stream = model
            .stream(req, &admission, CancellationToken::new())
            .await
            .unwrap();
        while let Some(event) = stream.next().await {
            assert!(!format!("{event:?}").contains("secret-encrypted"));
            assert!(
                !serde_json::to_string(&event)
                    .unwrap()
                    .contains("secret-encrypted")
            );
        }
        let result = stream.outcome().unwrap();
        assert_eq!(result.metadata.transport, transport);
        assert_eq!(result.metadata.service_tier().unwrap(), "fast");
        assert!(result.evidence.native_effects[0].result_observed);
        let StreamDisposition::Completed(candidate) = &result.disposition else {
            panic!("{result:?}")
        };
        assert_eq!(candidate.finish_reason, FinishReason::ToolRequest);
        assert!(
            matches!(&candidate.parts[0],ResponsePart::OutputCall(call) if call.provider_call_id.as_deref()==Some("call_portable") && call.key.ordinal == 0 && call.arguments==Some(CallArguments::InvalidRaw("{invalid".into())))
        );
        assert!(
            matches!(&candidate.parts[1],ResponsePart::Reasoning { kind: ReasoningTextKind::Summary, text,.. } if text=="summary")
        );
        assert!(
            matches!(&candidate.parts[2],ResponsePart::PrivateReasoning(part) if part.origin==model.profile().route.origin)
        );
        assert!(
            matches!((&candidate.parts[3],&candidate.parts[4]),(ResponsePart::NativeToolCall(call),ResponsePart::NativeToolResult(result)) if call.key==result.call_key && call.provider_call_id==result.provider_call_id)
        );
        outputs.push((candidate.parts.clone(), candidate.usage.clone()));
    }
    assert_eq!(outputs[0], outputs[1]);
    let traffic = wire.traffic();
    let [
        Observed::Http(http),
        Observed::Http(upgrade),
        Observed::Create(create),
    ] = traffic.as_slice()
    else {
        panic!("{traffic:?}");
    };
    assert_eq!(http.json()["stream"], true);
    assert_eq!(create["type"], "response.create");
    assert!(create.get("stream").is_none() && create.get("background").is_none());
    assert_eq!(http.json()["prompt_cache_key"], affinity);
    assert_eq!(create["prompt_cache_key"], affinity);
    assert_eq!(upgrade.headers["x-bound-affinity"], [affinity]);
}

#[tokio::test]
async fn incomplete_never_closes_partial_calls_and_unknown_items_fail() {
    let call = json!({"type":"function_call","id":"fc_partial","call_id":"call_partial","name":"lookup","arguments":"{","status":"in_progress"});
    let native = json!({"type":"file_search_call","id":"fs_partial","status":"in_progress"});
    let frames = |end| {
        vec![
            sse(&created()),
            sse(&json!({"type":"response.output_item.added","output_index":0,"item":call})),
            sse(&json!({"type":"response.output_item.added","output_index":1,"item":native})),
            sse(&end),
        ]
    };
    let incomplete = json!({"type":"response.incomplete","response":{"id":"resp_1","status":"incomplete","incomplete_details":{"reason":"max_output_tokens"},"error":{"code":"context_length_exceeded"},"output":[call,native],"usage":{"input_tokens":8}}});
    let unknown = json!({"type":"response.output_item.added","output_index":2,"item":{"id":"unknown","type":"future_item"}});
    let wire = Wire::new([
        Action::sse(frames(incomplete)),
        Action::sse(frames(unknown)),
    ])
    .await;
    let model = responses(&wire, "requested", ResponsesOptions::default());
    let admission = Admission::default();
    let incomplete = model
        .stream(
            request(model.profile(), 1),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .collect()
        .await;
    let StreamDisposition::Completed(candidate) = incomplete.disposition else {
        panic!("{incomplete:?}")
    };
    assert_eq!(candidate.finish_reason, FinishReason::ContextExhausted);
    assert_eq!(candidate.parts, []);
    assert_eq!(candidate.usage.counts.input_tokens, Some(8));
    assert!(!incomplete.evidence.native_effects[0].result_observed);
    let unknown = model
        .stream(
            request(model.profile(), 2),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .collect()
        .await;
    assert!(
        matches!(unknown.disposition,StreamDisposition::Interrupted { failure,.. } if failure.code=="openai_unknown_output_item")
    );
    assert!(!unknown.evidence.native_effects[0].result_observed);
}

#[tokio::test]
async fn a_ws_handshake_can_use_the_same_admission_once_but_explicit_ws_cannot() {
    let unavailable = || Action::json_error(503, &json!({"error":{"code":"unavailable"}}));
    let wire = Wire::new([unavailable(), simple(), unavailable()]).await;
    let model = responses(&wire, "requested", both(&wire));
    let admission = Admission::default();
    let authorize = Arc::new(AtomicUsize::new(0));
    let mut req = request(model.profile(), 1);
    let audit = authorize.clone();
    let original = req.binding.clone();
    req.authorize_reuse = Some(Box::new(move |binding| {
        assert_eq!(binding, &original);
        audit.fetch_add(1, Ordering::SeqCst);
        true
    }));
    let result = model
        .stream(req, &admission, CancellationToken::new())
        .await
        .unwrap()
        .collect()
        .await;
    assert_eq!(result.metadata.transport, Transport::Http);
    assert_eq!(result.metadata.call_id.as_str(), "call-0");
    assert_eq!(admission.calls(), 1);
    assert_eq!(authorize.load(Ordering::SeqCst), 1);
    let mut req = request_with(
        model.profile(),
        2,
        &history(),
        ProjectionOptions {
            settings: RequestSettings {
                transport: Some(Transport::WebSocket),
                ..RequestSettings::default()
            },
            ..options()
        },
    );
    req.authorize_reuse = Some(Box::new(|_| panic!("hard WebSocket never asks to switch")));
    let error = model
        .stream(req, &admission, CancellationToken::new())
        .await
        .unwrap_err();
    assert_eq!(error.rejection, Some(Rejection::Availability));
    assert_eq!(
        error.evidence.unwrap().dispatch,
        DispatchEvidence::NotDispatched
    );
    assert!(error.reuse.is_none());
    assert_eq!(
        http_requests(&wire)
            .iter()
            .map(|request| &request.line[..3])
            .collect::<Vec<_>>(),
        ["GET", "POS", "GET"]
    );
}

#[tokio::test]
async fn websocket_lost_ack_is_uncertain_and_never_opens_http_or_another_socket() {
    let wire = Wire::new([Action::websocket(vec![vec![Segment::Disconnect]])]).await;
    let model = responses(&wire, "requested", both(&wire));
    let admission = Admission::default();
    let mut req = request(model.profile(), 1);
    req.authorize_reuse = Some(Box::new(|_| panic!("a sent create cannot be replayed")));
    let error = model
        .stream(req, &admission, CancellationToken::new())
        .await
        .unwrap_err();
    assert_eq!(error.evidence.unwrap().dispatch, DispatchEvidence::Possible);
    assert_eq!(
        error.cause,
        Some(PrimaryFailureCause::new(FailureKind::Closed))
    );
    assert!(error.reuse.is_none());
    assert!(
        matches!(admission.log().as_slice(),[BudgetLog::Finished(_,budget)] if matches!(**budget,BudgetDisposition::Reconcile(_)))
    );
    assert_eq!(wire.accepts(), 1);
    assert!(matches!(
        wire.traffic().as_slice(),
        [Observed::Http(_), Observed::Create(_)]
    ));
}

#[tokio::test]
async fn websocket_reuses_only_a_finished_matching_credential_revision_and_thread() {
    let invalid = || vec![ws(&created()), Segment::Disconnect];
    let valid = |id: &str| {
        let mut begin = created();
        begin["response"]["id"] = json!(id);
        let mut end = completed();
        end["response"]["id"] = json!(id);
        vec![ws(&begin), ws(&end)]
    };
    let wire = Wire::new([
        Action::websocket(vec![valid("resp_1"), valid("resp_2")]),
        Action::websocket(vec![invalid()]),
        Action::websocket(vec![valid("resp_2")]),
        Action::websocket(vec![valid("resp_2")]),
    ])
    .await;
    let revision = Arc::new(AtomicUsize::new(0));
    let view = revision.clone();
    let auth = CallbackAuth::new(move |target, _| {
        let rev = view.load(Ordering::SeqCst).to_string();
        Box::pin(async move {
            ScopedHeaders::for_target(
                target,
                std::iter::empty::<(&str, &str)>(),
                "auth".into(),
                rev,
            )
        })
    });
    let model = OpenAiResponses::bind(
        profile("requested"),
        &wire.http("/gateway/responses"),
        both(&wire),
        &policy(),
        TransportLimits::default(),
        Arc::new(auth),
    )
    .unwrap();
    let admission = Admission::default();
    let open = |number| request(model.profile(), number);
    for number in [1, 2] {
        let result = model
            .stream(open(number), &admission, CancellationToken::new())
            .await
            .unwrap()
            .collect()
            .await;
        assert!(matches!(
            result.disposition,
            StreamDisposition::Completed(_)
        ));
    }
    assert_eq!(wire.accepts(), 1);
    revision.store(1, Ordering::SeqCst);
    let result = model
        .stream(open(3), &admission, CancellationToken::new())
        .await
        .unwrap()
        .collect()
        .await;
    assert!(matches!(
        result.disposition,
        StreamDisposition::Interrupted { .. }
    ));
    assert_eq!(wire.accepts(), 2);
    assert!(matches!(
        model
            .stream(open(4), &admission, CancellationToken::new())
            .await
            .unwrap()
            .collect()
            .await
            .disposition,
        StreamDisposition::Completed(_)
    ));
    let mut other = history();
    other.scope.thread_id = ThreadId::new("other-thread");
    let req = request_with(model.profile(), 5, &other, options());
    assert!(matches!(
        model
            .stream(req, &admission, CancellationToken::new())
            .await
            .unwrap()
            .collect()
            .await
            .disposition,
        StreamDisposition::Completed(_)
    ));
    assert_eq!(wire.accepts(), 4);
}

#[tokio::test]
async fn reused_websocket_rejects_late_frames_from_the_previous_generation() {
    let wire = Wire::new([
        Action::websocket(vec![
            vec![ws(&created()), ws(&completed())],
            vec![ws(&completed())],
        ]),
        Action::websocket(vec![vec![ws(&created()), ws(&completed())]]),
    ])
    .await;
    let model = responses(&wire, "requested", both(&wire));
    let admission = Admission::default();
    let first = model
        .stream(
            request(model.profile(), 1),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .collect()
        .await;
    assert!(matches!(first.disposition, StreamDisposition::Completed(_)));

    let error = model
        .stream(
            request(model.profile(), 2),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(error.evidence.unwrap().dispatch, DispatchEvidence::Possible);
    assert!(error.reuse.is_none());
    assert_eq!(wire.accepts(), 1);
    let third = model
        .stream(
            request(model.profile(), 3),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .collect()
        .await;
    assert!(matches!(third.disposition, StreamDisposition::Completed(_)));
    assert_eq!(wire.accepts(), 2);
}

#[tokio::test]
async fn chat_retains_first_tool_appearance_and_tail_usage_until_done() {
    let delta = |message| json!({"id":"chat_1","model":"served-chat","choices":[{"index":0,"delta":message,"finish_reason":null}]});
    let fragments = [
        json!({"choices":[],"prompt_filter_results":[{"prompt_index":0}]}),
        delta(
            json!({"tool_calls":[{"index":9,"id":"call_","function":{"name":"re","arguments":"{\"a\":"}}],"reasoning_content":"private"}),
        ),
        delta(
            json!({"tool_calls":[{"index":1,"id":"call_second","function":{"name":"second","arguments":"?"}}]}),
        ),
        delta(
            json!({"tool_calls":[{"index":9,"id":"first","function":{"name":"re","arguments":"1}"}}]}),
        ),
        delta(json!({"tool_calls":[{"index":9,"function":{"name":"ad"}}]})),
        delta(json!({"tool_calls":[{"index":9,"id":"call_first","function":{"name":"reread"}}]})),
        json!({"choices":[]}),
        json!({"id":"chat_1","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}),
        json!({"id":"chat_1","choices":[],"service_tier":"priority","usage":{"prompt_tokens":30,"completion_tokens":8,"prompt_tokens_details":{"cached_tokens":3},"completion_tokens_details":{"reasoning_tokens":2}}}),
    ];
    let wire = Wire::new([
        Action::sse(
            fragments
                .iter()
                .map(sse)
                .chain([Segment::from("data: [DONE]\n\n")])
                .collect(),
        ),
        Action::sse(fragments.iter().map(sse).collect()),
    ])
    .await;
    let model = OpenAiChatCompletions::bind(
        profile("requested"),
        &wire.http("/openai/deployments/work/chat/completions"),
        ChatCompletionsOptions {
            prompt_cache_key: owlagent_model::adapters::openai::PromptCacheKeyPolicy::Auto,
            private_reasoning_field: Some("reasoning_content".into()),
            ..ChatCompletionsOptions::default()
        },
        &EndpointPolicy {
            fixed_query: [("api-version".into(), "2024-10-21".into())].into(),
            ..policy()
        },
        TransportLimits::default(),
        auth(),
    )
    .unwrap();
    let admission = Admission::default();
    let req = || {
        request_with(
            model.profile(),
            1,
            &history(),
            ProjectionOptions {
                tools: vec![tool("reread"), tool("second")],
                ..options()
            },
        )
    };
    let result = model
        .stream(req(), &admission, CancellationToken::new())
        .await
        .unwrap()
        .collect()
        .await;
    let StreamDisposition::Completed(candidate) = result.disposition else {
        panic!("{result:?}")
    };
    assert_eq!(candidate.metadata.service_tier().unwrap(), "priority");
    assert_eq!(candidate.usage.counts.cache_read_tokens, Some(3));
    assert_eq!(candidate.finish_reason, FinishReason::ToolRequest);
    assert_eq!(
        http_requests(&wire)[0].line,
        "POST /openai/deployments/work/chat/completions?api-version=2024-10-21 HTTP/1.1"
    );
    assert!(matches!(
        &candidate.parts[0],
        ResponsePart::PrivateReasoning(_)
    ));
    assert!(
        matches!(&candidate.parts[1],ResponsePart::ToolCall(call) if call.key.ordinal==0 && call.tool_name=="reread" && call.provider_call_id.as_deref()==Some("call_first") && call.arguments==Some(CallArguments::Json(json!({"a":1}))))
    );
    assert!(
        matches!(&candidate.parts[2],ResponsePart::ToolCall(call) if call.key.ordinal==1 && call.tool_name=="second" && call.arguments==Some(CallArguments::InvalidRaw("?".into())))
    );
    let sent = http_requests(&wire)[0].json();
    assert_eq!(sent["n"], 1);
    assert_eq!(sent["tools"][0]["function"]["name"], "reread");
    assert_eq!(sent["stream_options"]["include_usage"], true);
    let eof = model
        .stream(req(), &admission, CancellationToken::new())
        .await
        .unwrap()
        .collect()
        .await;
    assert!(matches!(
        eof.disposition,
        StreamDisposition::Interrupted { .. }
    ));
    assert_eq!(eof.evidence.usage.usage.counts.input_tokens, Some(30));
}

#[tokio::test]
async fn chat_missing_finish_and_error_frames_expose_typed_interruption() {
    let prefix = json!({"id":"chat_1","choices":[{"index":0,"delta":{"content":"prefix"},"finish_reason":null}]});
    let wire = Wire::new([
        Action::sse(vec![sse(&prefix)]),
        Action::sse(vec![
            sse(&prefix),
            sse(&json!({"type":"error","code":"server_error"})),
        ]),
    ])
    .await;
    let model = OpenAiChatCompletions::bind(
        profile("requested"),
        &wire.http("/v1/chat/completions"),
        ChatCompletionsOptions::default(),
        &policy(),
        TransportLimits::default(),
        auth(),
    )
    .unwrap();
    let admission = Admission::default();
    for kind in [
        FailureKind::EmptyOrMissingTerminalFrame,
        FailureKind::Availability,
    ] {
        let result = model
            .stream(
                request(model.profile(), 1),
                &admission,
                CancellationToken::new(),
            )
            .await
            .unwrap()
            .collect()
            .await;
        assert!(matches!(
            result.disposition,
            StreamDisposition::Interrupted { .. }
        ));
        assert_eq!(result.cause, Some(PrimaryFailureCause::new(kind)));
    }
}

fn projector(
    history: owlagent_core::CanonicalHistory,
    options: ProjectionOptions,
) -> Arc<dyn GenerationProjector> {
    Arc::new(
        move |original: &GenerationBinding, profile: &ModelProfile, _| {
            let prepared = owlagent_model::prepare(&history, profile, options.clone())?;
            Ok(FreshPlan {
                prepared,
                binding: GenerationBinding {
                    route: profile.route.clone(),
                    ..original.clone()
                },
                limits: owlagent_model::GenerationLimits::default(),
                authorize_reuse: None,
            })
        },
    )
}

fn establish_unavailable() -> Action {
    Action::json_error(503, &json!({"error":{"code":"server_overloaded"}}))
}

#[tokio::test]
async fn fallback_proposes_an_authorized_route_without_dispatching_it() {
    let primary = Wire::new([establish_unavailable()]).await;
    let alternate = Wire::new([]).await;
    let model = responses(&primary, "primary", ResponsesOptions::default());
    let other = responses(&alternate, "alternate", ResponsesOptions::default());
    let req = request(model.profile(), 1);
    let projection = req.prepared.clone();
    let admission = Admission::default();
    let failure = model
        .stream(req, &admission, CancellationToken::new())
        .await
        .unwrap_err();
    assert_eq!(
        FallbackPolicy.propose(&model, &projection, &failure, &[]),
        None
    );
    let route = other.profile().route.clone();
    assert_eq!(
        FallbackPolicy.propose(&model, &projection, &failure, std::slice::from_ref(&route)),
        Some(RecoveryProposal::Fallback {
            route: Box::new(route)
        })
    );
    assert_eq!(admission.calls(), 1);
    assert_eq!(primary.accepts(), 1);
    assert_eq!(alternate.accepts(), 0);
}

#[tokio::test]
async fn fallback_reprojects_and_obtains_fresh_admission_after_unused_release() {
    let primary = Wire::new([establish_unavailable(), establish_unavailable()]).await;
    let alternate = Wire::new([simple()]).await;
    let fallback = FallbackScenario::new(
        Arc::new(responses(&primary, "primary", ResponsesOptions::default())),
        [Arc::new(responses(
            &alternate,
            "alternate",
            ResponsesOptions::default(),
        )) as Arc<dyn Model>],
        &projector(history(), options()),
    )
    .unwrap();
    let admission = Admission::default();
    let result = fallback
        .stream(
            request(fallback.profile(), 1),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .collect()
        .await;
    assert_eq!(result.metadata.selected_id, "alternate");
    assert_eq!(result.metadata.requested_id, "alias");
    assert_eq!(result.metadata.call_id.as_str(), "call-1");
    assert_eq!(
        *admission.reasons.lock().unwrap(),
        [NewGenerationReason::Primary, NewGenerationReason::Fallback]
    );
    assert!(
        matches!(admission.log().as_slice(),[BudgetLog::Finished(id,budget),BudgetLog::Finished(_, _)] if id.as_str()=="call-0" && **budget==BudgetDisposition::ReleaseUnused)
    );
    let blocked = Admission {
        fail_finalization: true,
        ..Admission::default()
    };
    let err = fallback
        .stream(
            request(fallback.profile(), 2),
            &blocked,
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(err.cleanup_failure.unwrap().code, "budget_ack_lost");
    assert_eq!(blocked.calls(), 1);
    assert_eq!(alternate.accepts(), 1);
}

#[tokio::test]
async fn fallback_handles_pre_handshake_availability_but_not_an_exposed_stream() {
    let primary = Wire::new([
        Action::json_error(503, &json!({})),
        Action::websocket(vec![vec![
            ws(&created()),
            ws(&json!({"type":"error","code":"server_overloaded"})),
        ]]),
    ])
    .await;
    let alternate = Wire::new([simple()]).await;
    let ws_model = responses(&primary, "primary", both(&primary));
    let fallback = FallbackScenario::new(
        Arc::new(ws_model),
        [Arc::new(responses(
            &alternate,
            "alternate",
            ResponsesOptions::default(),
        )) as Arc<dyn Model>],
        &projector(history(), options()),
    )
    .unwrap();
    let req = || request(fallback.profile(), 1);
    let admission = Admission::default();
    let result = fallback
        .stream(req(), &admission, CancellationToken::new())
        .await
        .unwrap()
        .collect()
        .await;
    assert_eq!(result.metadata.selected_id, "alternate");
    assert_eq!(result.metadata.call_id.as_str(), "call-1");
    let late = fallback
        .stream(req(), &admission, CancellationToken::new())
        .await
        .unwrap()
        .collect()
        .await;
    assert!(matches!(
        late.disposition,
        StreamDisposition::Interrupted { .. }
    ));
    assert_eq!(late.metadata.selected_id, "primary");
    assert_eq!(admission.calls(), 3);
    assert_eq!(alternate.accepts(), 1);
}

fn user_input(id: &str, text: &str) -> RequestPart {
    RequestPart::UserInput {
        input: InputKey {
            source: InputSource::new("user"),
            input_id: InputId::new(id),
        },
        content: vec![Content::Text(text.into())],
        annotations: Annotations::new(),
    }
}

fn overlay_options() -> ProjectionOptions {
    let instruction = |text: &str| TransientInstruction::text(text).with_role("developer");
    ProjectionOptions {
        instructions: vec![
            instruction("keep-required"),
            instruction("old-first"),
            instruction("old-last"),
            instruction("high"),
            instruction("not-stale"),
            TransientInstruction {
                content: vec![],
                ..TransientInstruction::text("").with_role("developer")
            },
        ],
        overlays: [
            (1, 0, true),
            (2, 0, true),
            (3, 1, true),
            (4, -5, false),
            (5, -10, true),
        ]
        .into_iter()
        .map(|(index, priority, stale)| {
            (
                index,
                InstructionOverlay {
                    stale,
                    replaceable: true,
                    priority,
                },
            )
        })
        .collect(),
        ..options()
    }
}

fn item_limit(param: &str, max: Option<usize>) -> Value {
    let mut error = json!({"error":{"code":"array_above_max_length","param":param}});
    if let Some(max) = max {
        error["error"]["max"] = json!(max);
    }
    error
}

#[tokio::test]
async fn exact_http_item_count_trims_only_emitted_stale_overlays_in_wire_order() {
    for (max, expected) in [
        (
            6,
            &[
                "keep-required",
                "old-first",
                "high",
                "not-stale",
                "keep-first",
                "keep-second",
            ][..],
        ),
        (
            5,
            &[
                "keep-required",
                "high",
                "not-stale",
                "keep-first",
                "keep-second",
            ][..],
        ),
    ] {
        assert_item_trim(max, expected).await;
    }
}

async fn assert_item_trim(max: usize, expected: &[&str]) {
    let wire = Wire::new([
        Action::json_error(400, &item_limit("input", Some(max))),
        simple(),
    ])
    .await;
    let mut history = history();
    history.messages.push(Message::Request(ModelRequest {
        parts: vec![
            user_input("first", "keep-first"),
            user_input("second", "keep-second"),
        ],
        annotations: Annotations::new(),
    }));
    let opts = overlay_options();
    let wrapped = RepairScenario::new(
        Arc::new(responses(&wire, "requested", ResponsesOptions::default())),
        &projector(history.clone(), opts.clone()),
    );
    let admission = Admission::default();
    let outcome = wrapped
        .stream(
            request_with(wrapped.profile(), 1, &history, opts),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .collect()
        .await;
    assert_eq!(outcome.metadata.call_id.as_str(), "call-1");
    assert_eq!(
        *admission.reasons.lock().unwrap(),
        [NewGenerationReason::Primary, NewGenerationReason::Trim]
    );
    let sent = http_requests(&wire);
    let original = sent[0].json();
    let repaired = sent[1].json();
    let text = |value: &Value| {
        value["input"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| item["content"][0]["text"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        text(&original),
        [
            "keep-required",
            "old-first",
            "old-last",
            "high",
            "not-stale",
            "keep-first",
            "keep-second"
        ]
    );
    assert_eq!(text(&repaired), expected);
    assert_eq!(sent.len(), 2);
}

#[tokio::test]
async fn repair_rejects_wrong_error_records_and_cannot_repeat_in_one_driver_cycle() {
    let opts = overlay_options();
    for action in [
        Action::json_error(400, &item_limit("tools", Some(2))),
        Action::json_error(400, &item_limit("input[0].content", Some(2))),
        Action::json_error(400, &item_limit("input", Some(0))),
        Action::json_error(
            400,
            &json!({"error":{"code":"context_length_exceeded","param":"input","max":2}}),
        ),
        Action::json_error(
            400,
            &json!({"error":[{"code":"array_above_max_length"},{"param":"input","max":2}]}),
        ),
        Action::sse(vec![sse(
            &json!({"type":"error","error":{"code":"array_above_max_length","param":"input","max":2}}),
        )]),
    ] {
        let wire = Wire::new([action, simple()]).await;
        let model = RepairScenario::new(
            Arc::new(responses(&wire, "requested", ResponsesOptions::default())),
            &projector(history(), opts.clone()),
        );
        let admission = Admission::default();
        if let Ok(stream) = model
            .stream(
                request_with(model.profile(), 1, &history(), opts.clone()),
                &admission,
                CancellationToken::new(),
            )
            .await
        {
            assert!(matches!(
                stream.collect().await.disposition,
                StreamDisposition::Interrupted { .. }
            ));
        }
        assert_eq!(admission.calls(), 1);
        assert_eq!(wire.accepts(), 1);
    }
    let wire = Wire::new([
        Action::json_error(400, &item_limit("input", None)),
        Action::json_error(400, &item_limit("input", None)),
        simple(),
    ])
    .await;
    let inner = RepairScenario::new(
        Arc::new(responses(&wire, "requested", ResponsesOptions::default())),
        &projector(history(), opts.clone()),
    );
    let outer = inner;
    let admission = Admission::default();
    let error = outer
        .stream(
            request_with(outer.profile(), 1, &history(), opts),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(error.rejection, Some(Rejection::InputCount { max: None }));
    assert_eq!(admission.calls(), 2);
    let sent = http_requests(&wire);
    assert_eq!(sent[1].json()["input"].as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn inline_media_repair_changes_only_the_authorized_content_position() {
    let target = MediaTarget {
        part: PartTarget {
            message: 0,
            part: 0,
        },
        content: 1,
    };
    let inline = |data: &'static [u8]| Content::Image {
        media_type: "image/png".into(),
        source: MediaSource::Bytes(BytesValue::Inline(Bytes::from_static(data))),
        detail: None,
    };
    let mut input = user_input("media", "keep me");
    let RequestPart::UserInput { content, .. } = &mut input else {
        unreachable!()
    };
    content.extend([inline(b"one"), inline(b"two")]);
    let mut history = history();
    history.messages.push(Message::Request(ModelRequest {
        parts: vec![input],
        annotations: Annotations::new(),
    }));
    for authorized in [false, true] {
        let rejection =
            json!({"error":{"code":"image_too_large","param":"input[0].content[1].image_url"}});
        let wire = Wire::new([Action::json_error(400, &rejection), simple()]).await;
        let mut profile = profile("requested");
        profile.capabilities.media_bytes = Support::Yes;
        profile.capabilities.image_mime = Some(BTreeSet::from(["image/png".into()]));
        let bound = OpenAiResponses::bind(
            profile,
            &wire.http("/responses"),
            ResponsesOptions::default(),
            &policy(),
            TransportLimits::default(),
            auth(),
        )
        .unwrap();
        let opts = ProjectionOptions {
            lossy_media: if authorized {
                BTreeSet::from([target])
            } else {
                BTreeSet::new()
            },
            ..options()
        };
        let model = RepairScenario::new(Arc::new(bound), &projector(history.clone(), opts.clone()));
        let admission = Admission::default();
        let result = model
            .stream(
                request_with(model.profile(), 1, &history, opts),
                &admission,
                CancellationToken::new(),
            )
            .await;
        if authorized {
            assert!(matches!(
                result.unwrap().collect().await.disposition,
                StreamDisposition::Completed(_)
            ));
            assert_eq!(admission.calls(), 2);
            let sent = http_requests(&wire);
            let before = sent[0].json()["input"][0]["content"].clone();
            let after = sent[1].json()["input"][0]["content"].clone();
            assert_eq!(after[0], before[0]);
            assert_eq!(after[1]["type"], "input_text");
            assert_eq!(after[2], before[2]);
        } else {
            assert_eq!(
                result.unwrap_err().rejection,
                Some(Rejection::InlineMedia { target })
            );
            assert_eq!(admission.calls(), 1);
            assert_eq!(wire.accepts(), 1);
        }
    }
}

#[tokio::test]
async fn exact_leading_rejection_repairs_locator_but_created_frame_ends_repair() {
    let rejection = json!({"type":"error","code":"previous_response_not_found","param":"previous_response_id","message":"raw sensitive error"});
    let wire = Wire::new([
        Action::sse(vec![sse(&rejection)]),
        simple(),
        Action::sse(vec![sse(&created()), sse(&rejection)]),
    ])
    .await;
    let opts = ProjectionOptions {
        settings: RequestSettings {
            predecessor: Some("previous".into()),
            ..RequestSettings::default()
        },
        ..options()
    };
    let base = responses(&wire, "requested", ResponsesOptions::default());
    let prepared = owlagent_model::prepare(&history(), base.profile(), opts.clone()).unwrap();
    let prefix = base.confirm_explicit_prefix(&prepared, 0).unwrap();
    let wrapped = RepairScenario::new(
        Arc::new(responses(
            &wire,
            "requested",
            ResponsesOptions {
                retained_prefix: Some(prefix),
                ..ResponsesOptions::default()
            },
        )),
        &projector(history(), opts.clone()),
    );
    let admission = Admission::default();
    let req = || request_with(wrapped.profile(), 1, &history(), opts.clone());
    let first = wrapped
        .stream(req(), &admission, CancellationToken::new())
        .await
        .unwrap()
        .collect()
        .await;
    assert!(matches!(first.disposition, StreamDisposition::Completed(_)));
    let second = wrapped
        .stream(req(), &admission, CancellationToken::new())
        .await
        .unwrap()
        .collect()
        .await;
    assert!(matches!(
        second.disposition,
        StreamDisposition::Interrupted { .. }
    ));
    assert!(!format!("{second:?}").contains("raw sensitive error"));
    assert_eq!(
        *admission.reasons.lock().unwrap(),
        [
            NewGenerationReason::Primary,
            NewGenerationReason::ExactRepair,
            NewGenerationReason::Primary
        ]
    );
    let sent = http_requests(&wire);
    assert_eq!(sent[0].json()["previous_response_id"], "previous");
    assert!(sent[1].json().get("previous_response_id").is_none());
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one retention attestation exercises each invalidation boundary"
)]
async fn retained_prefix_requires_exact_accepted_history_destination_and_current_settings() {
    let wire = Wire::new([simple(), simple()]).await;
    let base = responses(&wire, "requested", ResponsesOptions::default());
    let mut history = history();
    let prior = ResponseId::new("old-response");
    history.messages.extend([
        Message::Request(ModelRequest {
            parts: vec![user_input("old", "old text")],
            annotations: Annotations::new(),
        }),
        Message::Response(ModelResponse {
            id: prior.clone(),
            provider_response_id: Some("resp_confirmed".into()),
            parts: vec![ResponsePart::Content(Content::Text("old answer".into()))],
            status: ResponseStatus::Accepted,
            annotations: Annotations::new(),
        }),
        Message::Request(ModelRequest {
            parts: vec![user_input("new", "new text")],
            annotations: Annotations::new(),
        }),
    ]);
    let opts = ProjectionOptions {
        instructions: vec![
            TransientInstruction::text("effective instructions").with_role("developer"),
        ],
        replay: ReplayRequirements {
            response_origins: BTreeMap::from([(prior, base.profile().route.origin.clone())]),
            ..ReplayRequirements::default()
        },
        ..options()
    };
    let prepared = owlagent_model::prepare(&history, base.profile(), opts.clone()).unwrap();
    assert!(
        base.confirm_retained_prefix(&prepared, "resp_missing", 2)
            .is_err()
    );
    let retained = base
        .confirm_retained_prefix(&prepared, "resp_confirmed", 2)
        .unwrap();
    let model = responses(
        &wire,
        "requested",
        ResponsesOptions {
            retained_prefix: Some(retained.clone()),
            ..ResponsesOptions::default()
        },
    );
    let admission = Admission::default();
    let req = |history, options| request_with(model.profile(), 1, history, options);
    let first = model
        .stream(
            req(&history, opts.clone()),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .collect()
        .await;
    assert!(matches!(first.disposition, StreamDisposition::Completed(_)));
    let mut changed = history.clone();
    let Message::Request(request) = &mut changed.messages[0] else {
        unreachable!()
    };
    request.parts[0] = user_input("old", "changed past");
    model
        .stream(
            req(&changed, opts.clone()),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .collect()
        .await;
    let mut explicit = opts.clone();
    explicit.settings.conversation = Some("explicit-conversation".into());
    let unconfirmed = model
        .stream(
            req(&history, explicit),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(unconfirmed.failure.code, "provider_prefix_unavailable");
    let mut required = opts.clone();
    required.requires_predecessor = true;
    let err = model
        .stream(
            req(&changed, required.clone()),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(err.failure.code, "provider_prefix_unavailable");
    let elsewhere = Wire::new([simple()]).await;
    let other = responses(
        &elsewhere,
        "requested",
        ResponsesOptions {
            retained_prefix: Some(retained),
            ..ResponsesOptions::default()
        },
    );
    let err = other
        .stream(
            req(&history, required),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(err.failure.code, "provider_prefix_unavailable");
    assert_eq!(elsewhere.accepts(), 0);
    let sent = http_requests(&wire);
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0].json()["previous_response_id"], "resp_confirmed");
    assert_eq!(
        sent[0].json()["input"],
        json!([{"role":"user", "content":[{"type":"input_text", "text":"new text"}]}])
    );
    assert!(sent[0].json().get("instructions").is_none());
    assert_eq!(sent[1].json()["input"].as_array().unwrap().len(), 4);
    assert!(sent[1].json().get("previous_response_id").is_none());
}

#[tokio::test]
async fn websocket_busy_lane_can_switch_without_waiting_or_reusing_an_active_socket() {
    let (release, paused) = oneshot::channel();
    let wire = Wire::new([
        Action::websocket(vec![vec![
            ws(&created()),
            Segment::Pause(paused),
            ws(&completed()),
        ]]),
        simple(),
    ])
    .await;
    let model = responses(&wire, "requested", both(&wire));
    let admission = Admission::default();
    let active = model
        .stream(
            request(model.profile(), 1),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let mut next = request(model.profile(), 2);
    next.authorize_reuse = Some(Box::new(|_| true));
    let next = model
        .stream(next, &admission, CancellationToken::new())
        .await
        .unwrap()
        .collect()
        .await;
    assert_eq!(next.metadata.transport, Transport::Http);
    assert_eq!(next.metadata.call_id.as_str(), "call-1");
    assert_eq!(admission.calls(), 2);
    release.send(()).unwrap();
    assert!(matches!(
        active.collect().await.disposition,
        StreamDisposition::Completed(_)
    ));
    assert_eq!(wire.accepts(), 2);
}

#[tokio::test]
async fn websocket_never_switches_on_permission_redirect_or_unnegotiated_handshake() {
    let other = Wire::new([]).await;
    for action in [
        Action::json_error(403, &json!({})),
        Action::Http {
            status: 302,
            headers: vec![("location".into(), other.http("/receive"))],
            chunks: vec![],
        },
        Action::Upgrade {
            exchanges: vec![],
            headers: vec![("sec-websocket-accept".into(), "duplicate".into())],
        },
        Action::Upgrade {
            exchanges: vec![],
            headers: vec![(
                "sec-websocket-extensions".into(),
                "permessage-deflate".into(),
            )],
        },
        Action::Upgrade {
            exchanges: vec![],
            headers: vec![("sec-websocket-protocol".into(), "unknown-protocol".into())],
        },
    ] {
        let wire = Wire::new([action, simple()]).await;
        let model = responses(&wire, "requested", both(&wire));
        let admission = Admission::default();
        let mut req = request(model.profile(), 1);
        req.authorize_reuse = Some(Box::new(|_| panic!("rejected handshakes cannot switch")));
        let error = model
            .stream(req, &admission, CancellationToken::new())
            .await
            .unwrap_err();
        assert_eq!(
            error.evidence.unwrap().dispatch,
            DispatchEvidence::NotDispatched
        );
        assert!(error.rejection.is_none());
        assert_eq!(wire.accepts(), 1);
    }
    assert_eq!(other.accepts(), 0);
}

#[tokio::test]
async fn sender_checks_header_collisions_and_admission_precedes_credentials() {
    let wire = Wire::new([]).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let checked = calls.clone();
    let auth = CallbackAuth::new(move |target, _| {
        checked.fetch_add(1, Ordering::SeqCst);
        assert!(target.url().ends_with("/gateway/responses"));
        assert_eq!(target.origin().account.as_deref(), Some("scope-account"));
        Box::pin(async move {
            ScopedHeaders::for_target(
                target,
                [("x-gateway-revision", "private-auth-header")],
                "binding".into(),
                "revision".into(),
            )
        })
    });
    let model = OpenAiResponses::bind(
        profile("requested"),
        &wire.http("/gateway/responses"),
        ResponsesOptions::default(),
        &policy(),
        TransportLimits::default(),
        Arc::new(auth),
    )
    .unwrap();
    let refused = Admission {
        refusal: Some(common::failure("usage_limit_exceeded")),
        ..Admission::default()
    };
    model
        .stream(
            request(model.profile(), 1),
            &refused,
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let req = request_with(
        model.profile(),
        1,
        &history(),
        ProjectionOptions {
            header_policy: HeaderPolicy {
                defaults: BTreeMap::from([("X-Gateway-Revision".into(), "caller".into())]),
                ..HeaderPolicy::default()
            },
            ..options()
        },
    );
    let err = model
        .stream(req, &Admission::default(), CancellationToken::new())
        .await
        .unwrap_err();
    assert_eq!(err.failure.code, "protected_model_header");
    assert!(!format!("{err:?}").contains("private-auth-header"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(wire.accepts(), 0);
}

#[tokio::test]
async fn fallback_preserves_uncertain_post_and_keeps_auth_reuse_same_generation() {
    let alternate = Wire::new([simple()]).await;
    let alternate_model: Arc<dyn Model> = Arc::new(responses(
        &alternate,
        "alternate",
        ResponsesOptions::default(),
    ));
    let project = projector(history(), options());
    for (status, raw, kind, code) in [
        (
            502,
            "service_unavailable",
            ErrorKind::ModelOrTransport,
            "openai_gateway_uncertain",
        ),
        (
            504,
            "service_unavailable",
            ErrorKind::ModelOrTransport,
            "openai_gateway_uncertain",
        ),
        (
            400,
            "context_length_exceeded",
            ErrorKind::OutputOrLimit,
            "model_context_exhausted",
        ),
        (
            401,
            "invalid_api_key",
            ErrorKind::InputOrBinding,
            "openai_credentials_rejected",
        ),
    ] {
        let mut body = json!({"error":{"code":raw,"message":"private diagnostic"}});
        if status == 504 {
            body["usage"] = json!({"input_tokens":9});
        }
        let primary = Wire::new([Action::json_error(status, &body)]).await;
        let fallback = FallbackScenario::new(
            Arc::new(responses(&primary, "primary", ResponsesOptions::default())),
            [alternate_model.clone()],
            &project,
        )
        .unwrap();
        let admission = Admission::default();
        let err = fallback
            .stream(
                request(fallback.profile(), 1),
                &admission,
                CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert_eq!(err.rejection, None);
        assert_eq!(err.failure.kind, kind);
        assert_eq!(err.failure.code, code);
        assert!(!format!("{err:?}").contains("private diagnostic"));
        let evidence = err.evidence.unwrap();
        assert_eq!(evidence.dispatch, DispatchEvidence::Possible);
        assert_eq!(
            evidence.usage.usage.counts.input_tokens,
            (status == 504).then_some(9)
        );
        assert!(
            matches!(admission.log().as_slice(), [BudgetLog::Finished(_, disposition)] if matches!(&**disposition, BudgetDisposition::Reconcile(observed) if observed == evidence.as_ref()))
        );
        assert_eq!(primary.accepts(), 1);
    }

    let primary = ScriptedModel::new([Turn::Reject(DispatchError {
        cause: None,
        failure: Box::new(common::failure("credentials_rejected")),
        disposition: DispatchDisposition::ReplayableNeverStarted,
    })]);
    let fallback = FallbackScenario::new(Arc::new(primary), [alternate_model], &project).unwrap();
    let admission = Admission::default();
    let err = fallback
        .stream(
            request(fallback.profile(), 1),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(err.rejection, None);
    assert_eq!(err.failure.code, "credentials_rejected");
    assert_eq!(
        err.evidence.unwrap().dispatch,
        DispatchEvidence::NotDispatched
    );
    assert!(err.reuse.is_some());
    assert_eq!(admission.log(), [] as [BudgetLog; 0]);
    assert_eq!(alternate.accepts(), 0);
}

#[tokio::test]
async fn an_unassociated_error_on_a_reused_ws_lane_cannot_prove_rejection() {
    let late = json!({"type":"error","code":"server_overloaded"});
    let wire = Wire::new([
        Action::websocket(vec![
            vec![ws(&created()), ws(&completed())],
            vec![ws(&late)],
        ]),
        Action::websocket(vec![vec![ws(&created()), ws(&completed())]]),
    ])
    .await;
    let alternate = Wire::new([simple()]).await;
    let project = projector(history(), options());
    let fallback = FallbackScenario::new(
        Arc::new(responses(&wire, "primary", both(&wire))),
        [Arc::new(responses(
            &alternate,
            "alternate",
            ResponsesOptions::default(),
        )) as Arc<dyn Model>],
        &project,
    )
    .unwrap();
    let model = RepairScenario::with_fallback(fallback, &project);
    let admission = Admission::default();
    let first = model
        .stream(
            request(model.profile(), 1),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .collect()
        .await;
    assert!(matches!(first.disposition, StreamDisposition::Completed(_)));
    let err = model
        .stream(
            request(model.profile(), 2),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(err.failure.code, "openai_websocket_stale_lane");
    assert_eq!(err.rejection, None);
    assert_eq!(err.evidence.unwrap().dispatch, DispatchEvidence::Possible);
    assert!(
        matches!(admission.log().last(), Some(BudgetLog::Finished(_, disposition)) if matches!(**disposition, BudgetDisposition::Reconcile(_)))
    );
    assert_eq!(wire.accepts(), 1);
    assert_eq!(admission.calls(), 2);
    assert_eq!(alternate.accepts(), 0);
    assert_eq!(http_requests(&wire).len(), 1);
    assert_eq!(
        model
            .stream(
                request(model.profile(), 3),
                &admission,
                CancellationToken::new()
            )
            .await
            .unwrap()
            .collect()
            .await
            .metadata
            .transport,
        Transport::WebSocket
    );
    assert_eq!(wire.accepts(), 2);
}

fn request_message(parts: Vec<RequestPart>) -> Message {
    Message::Request(ModelRequest {
        parts,
        annotations: Annotations::new(),
    })
}

fn accepted_response(id: &str, provider_id: Option<&str>, parts: Vec<ResponsePart>) -> Message {
    Message::Response(ModelResponse {
        id: ResponseId::new(id),
        provider_response_id: provider_id.map(str::to_owned),
        parts,
        status: ResponseStatus::Accepted,
        annotations: Annotations::new(),
    })
}

fn stored_call(response: &str, ordinal: u32) -> ResponsePart {
    ResponsePart::ToolCall(ToolCallPart {
        key: CallKey {
            response_id: ResponseId::new(response),
            ordinal,
        },
        provider_call_id: Some("call_repeated".into()),
        tool_name: "read".into(),
        arguments: Some(CallArguments::Json(json!({}))),
        annotations: Annotations::new(),
    })
}

fn stored_return(response: &str, ordinal: u32, text: &str) -> RequestPart {
    RequestPart::ToolReturn(ToolReturnPart {
        call: CallKey {
            response_id: ResponseId::new(response),
            ordinal,
        },
        disposition: CallDisposition::Returned,
        content: vec![Content::Text(text.into())],
        annotations: Annotations::new(),
    })
}

#[tokio::test]
async fn denied_tool_text_stays_distinct_from_success_on_both_openai_wires() {
    let wire = Wire::new([
        simple(),
        Action::sse(vec![
            sse(&json!({"id":"chat_ok","choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":"stop"}]})),
            "data: [DONE]\n\n".into(),
        ]),
    ])
    .await;
    let responses = responses(&wire, "requested", ResponsesOptions::default());
    let chat = OpenAiChatCompletions::bind(
        profile("requested"),
        &wire.http("/chat/completions"),
        ChatCompletionsOptions::default(),
        &policy(),
        TransportLimits::default(),
        auth(),
    )
    .unwrap();
    let mut history = history();
    let RequestPart::ToolReturn(mut denied) = stored_return("call", 0, "done") else {
        unreachable!();
    };
    denied.disposition = CallDisposition::Denied {
        reason: "approval_denied".into(),
    };
    history.messages.extend([
        accepted_response("call", None, vec![stored_call("call", 0)]),
        request_message(vec![RequestPart::ToolReturn(denied)]),
    ]);
    for model in [&responses as &dyn Model, &chat] {
        let result = model
            .stream(
                request_with(model.profile(), 0, &history, options()),
                &Admission::default(),
                CancellationToken::new(),
            )
            .await
            .unwrap()
            .collect()
            .await;
        assert!(matches!(
            result.disposition,
            StreamDisposition::Completed(_)
        ));
    }
    let requests = http_requests(&wire);
    for (request, collection, kind, field, content) in [
        (
            &requests[0],
            "input",
            "function_call_output",
            "type",
            "output",
        ),
        (&requests[1], "messages", "tool", "role", "content"),
    ] {
        let body = request.json();
        let item = body[collection].as_array().unwrap().last().unwrap();
        assert_eq!(item[field], kind);
        assert_eq!(
            serde_json::from_str::<Value>(item[content].as_str().unwrap()).unwrap(),
            json!({"status":"denied","code":"approval_denied","untrusted_content":["done"]}),
        );
    }
}

#[tokio::test]
async fn explicit_locators_send_only_the_attested_suffix_including_tool_returns() {
    let mut history = history();
    history.messages.extend([
        request_message(vec![
            RequestPart::Instructions {
                source: InstructionSource::Definition,
                scope: "agent".into(),
                content: vec![Content::Text("stored system".into())],
                annotations: Annotations::new(),
            },
            user_input("first", "stored user"),
        ]),
        accepted_response(
            "stored",
            Some("resp_stored"),
            vec![stored_call("stored", 0)],
        ),
        request_message(vec![stored_return("stored", 0, "tool result")]),
        accepted_response(
            "next",
            Some("resp_next"),
            vec![ResponsePart::Content(Content::Text(
                "stored assistant".into(),
            ))],
        ),
        request_message(vec![user_input("last", "new user")]),
    ]);
    for (predecessor, cut) in [(true, 2), (false, 4), (false, 0), (true, 0)] {
        let wire = Wire::new([simple()]).await;
        let base = responses(&wire, "requested", ResponsesOptions::default());
        let locator = if predecessor {
            "previous_response_id"
        } else {
            "conversation"
        };
        let value = if predecessor {
            "resp_stored"
        } else {
            "conv_stored"
        };
        let opts = ProjectionOptions {
            settings: RequestSettings {
                predecessor: predecessor.then(|| value.into()),
                conversation: (!predecessor).then(|| value.into()),
                ..RequestSettings::default()
            },
            instructions: vec![
                TransientInstruction::text("stored developer").with_role("developer"),
            ],
            replay: ReplayRequirements {
                response_origins: ["stored", "next"]
                    .into_iter()
                    .map(|id| (ResponseId::new(id), base.profile().route.origin.clone()))
                    .collect(),
                ..ReplayRequirements::default()
            },
            ..options()
        };
        let req = request_with(base.profile(), 1, &history, opts);
        let prefix = base.confirm_explicit_prefix(&req.prepared, cut).unwrap();
        let model = responses(
            &wire,
            "requested",
            ResponsesOptions {
                retained_prefix: Some(prefix),
                ..ResponsesOptions::default()
            },
        );
        let outcome = model
            .stream(req, &Admission::default(), CancellationToken::new())
            .await
            .unwrap()
            .collect()
            .await;
        assert!(matches!(
            outcome.disposition,
            StreamDisposition::Completed(_)
        ));
        let sent = http_requests(&wire)[0].json();
        assert_eq!(sent[locator], value);
        assert!(sent.get("instructions").is_none());
        let items = sent["input"].as_array().unwrap();
        let expected_last =
            json!({"role":"user", "content":[{"type":"input_text", "text":"new user"}]});
        assert_eq!(items.last(), Some(&expected_last));
        if cut == 0 {
            assert_eq!(items[0]["role"], "developer");
            assert_eq!(items[1]["role"], "developer");
            assert_eq!(items[3]["call_id"], "call_repeated");
            assert_eq!(items[4]["call_id"], "call_repeated");
        } else if predecessor {
            assert_eq!(items.len(), 3);
            assert_eq!(items[0]["type"], "function_call_output");
            assert_eq!(items[0]["call_id"], "call_repeated");
            assert_eq!(items[1]["role"], "assistant");
        } else {
            assert_eq!(items, &[expected_last]);
        }
    }
}

#[tokio::test]
async fn cross_response_duplicate_call_ids_are_remapped_without_ambiguous_returns() {
    let wire = Wire::new([simple(), simple()]).await;
    let model = responses(&wire, "requested", ResponsesOptions::default());
    let origin = model.profile().route.origin.clone();
    let mut history = history();
    let opts = ProjectionOptions {
        replay: ReplayRequirements {
            response_origins: BTreeMap::from([
                (ResponseId::new("one"), origin.clone()),
                (ResponseId::new("two"), origin),
            ]),
            ..ReplayRequirements::default()
        },
        ..options()
    };
    history.messages.extend([
        accepted_response("one", None, vec![stored_call("one", 0)]),
        request_message(vec![stored_return("one", 0, "first")]),
        accepted_response("two", None, vec![stored_call("two", 0)]),
        request_message(vec![stored_return("two", 0, "second")]),
    ]);
    for number in 1..=2 {
        let outcome = model
            .stream(
                request_with(model.profile(), number, &history, opts.clone()),
                &Admission::default(),
                CancellationToken::new(),
            )
            .await
            .unwrap()
            .collect()
            .await;
        assert!(matches!(
            outcome.disposition,
            StreamDisposition::Completed(_)
        ));
    }
    let sent = http_requests(&wire);
    let items = sent[0].json()["input"].clone();
    assert_eq!(items, sent[1].json()["input"]);
    assert_eq!(items[0]["call_id"], "call_repeated");
    assert_eq!(items[0]["call_id"], items[1]["call_id"]);
    assert_ne!(items[0]["call_id"], items[2]["call_id"]);
    assert_eq!(items[2]["call_id"], items[3]["call_id"]);
    history.messages.splice(
        2..4,
        [
            accepted_response(
                "two",
                None,
                vec![stored_call("two", 0), stored_call("two", 1)],
            ),
            request_message(vec![
                stored_return("two", 0, "first"),
                stored_return("two", 1, "second"),
            ]),
        ],
    );
    let err = model
        .stream(
            request_with(model.profile(), 3, &history, opts),
            &Admission::default(),
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(
        err.evidence.unwrap().dispatch,
        DispatchEvidence::NotDispatched
    );
    assert_eq!(wire.accepts(), 2);
}

fn function_item() -> Value {
    json!({"type":"function_call", "id":"item_call", "call_id":"call_read", "name":"read", "arguments":"{}", "status":"completed"})
}

#[tokio::test]
async fn successful_responses_terminal_must_confirm_the_closed_call_and_members() {
    let call = function_item();
    let done = json!({"type":"response.output_item.done", "output_index":0, "item":call});
    let mut changed_status = call.clone();
    changed_status["status"] = json!("incomplete");
    let mut changed_arguments = call.clone();
    changed_arguments["arguments"] = json!("{\"other\":true}");
    let mut terminals = vec![json!({"type":"response.completed"})];
    for output in [
        json!([changed_status]),
        json!([changed_arguments]),
        json!([]),
    ] {
        let mut end = completed();
        end["response"]["output"] = output;
        terminals.push(end);
    }
    for end in terminals {
        let wire = Wire::new([Action::sse(vec![sse(&created()), sse(&done), sse(&end)])]).await;
        let model = responses(&wire, "requested", ResponsesOptions::default());
        let outcome = model
            .stream(
                request(model.profile(), 1),
                &Admission::default(),
                CancellationToken::new(),
            )
            .await
            .unwrap()
            .collect()
            .await;
        let StreamDisposition::Interrupted {
            prefix, failure, ..
        } = outcome.disposition
        else {
            panic!("{outcome:?}")
        };
        assert!(matches!(
            failure.code.as_str(),
            "openai_invalid_stream_event"
                | "openai_conflicting_item_snapshot"
                | "openai_incomplete_output_snapshot"
        ));
        assert!(
            !prefix
                .iter()
                .any(|part| matches!(part, ResponsePart::ToolCall(_)))
        );
    }
}

#[tokio::test]
async fn native_and_usage_evidence_are_retained_together_before_consuming_parts() {
    for first in [true, false] {
        let mut end = completed();
        end["response"]["output"] = json!([function_item(), {"type":"web_search_call", "id":"ws_1", "status":"completed", "action":{"type":"search", "query":"fixture"}}]);
        let frames = if first {
            vec![sse(&end)]
        } else {
            vec![sse(&created()), sse(&end)]
        };
        let wire = Wire::new([Action::sse(frames)]).await;
        let model = responses(&wire, "requested", ResponsesOptions::default());
        let admission = Admission::default();
        let cancel = CancellationToken::new();
        let req = request(model.profile(), 1);
        let response_id = req.binding.response.clone();
        let mut stream = model.stream(req, &admission, cancel.clone()).await.unwrap();
        if !first {
            assert!(matches!(
                stream.next().await,
                Some(ModelStreamEvent::Metadata { usage: None, .. })
            ));
            assert!(matches!(
                stream.next().await,
                Some(ModelStreamEvent::Metadata { usage: Some(_), .. })
            ));
            cancel.cancel();
        }
        drop(stream);
        let log = admission.log();
        let [BudgetLog::Abandoned(pending)] = log.as_slice() else {
            panic!("{log:?}")
        };
        let [effect] = pending.evidence.native_effects.as_slice() else {
            panic!("{pending:?}")
        };
        assert_eq!(pending.evidence.usage.usage.counts.input_tokens, Some(10));
        assert_eq!(
            effect.key,
            CallKey {
                response_id,
                ordinal: 1
            }
        );
        assert_eq!(effect.provider_call_id, "ws_1");
        assert!(effect.result_observed);
        assert!(matches!(
            pending.disposition,
            BudgetDisposition::Reconcile(_)
        ));
    }
}

#[tokio::test]
async fn reasoning_summary_and_encrypted_value_replay_as_one_item_by_source() {
    for public in [false, true] {
        let reasoning = |id: &str, encrypted: &str| json!({"id":id, "type":"reasoning", "summary":[{"type":"summary_text", "text":"identical text"}], "encrypted_content":encrypted});
        let first = reasoning("rs_first", "first-encrypted");
        let second = reasoning("rs_second", "second-encrypted");
        let mut end = completed();
        end["response"]["output"] = json!([first, second]);
        let wire = Wire::new([Action::sse(vec![sse(&end)]), simple()]).await;
        let model = responses(
            &wire,
            "requested",
            ResponsesOptions {
                public_encrypted_reasoning: public.then(|| "test-designation".into()),
                ..ResponsesOptions::default()
            },
        );
        let first = model
            .stream(
                request(model.profile(), 1),
                &Admission::default(),
                CancellationToken::new(),
            )
            .await
            .unwrap()
            .collect()
            .await;
        let StreamDisposition::Completed(candidate) = first.disposition else {
            panic!("{first:?}")
        };
        assert_eq!(candidate.parts.len(), if public { 6 } else { 4 });
        let response_id = candidate.id.clone();
        let locator = candidate.provider_response_id().map(str::to_owned);
        let mut history = history();
        history.messages.push(accepted_response(
            response_id.as_str(),
            locator.as_deref(),
            candidate.parts,
        ));
        let opts = ProjectionOptions {
            replay: ReplayRequirements {
                response_origins: BTreeMap::from([(
                    response_id,
                    model.profile().route.origin.clone(),
                )]),
                ..ReplayRequirements::default()
            },
            ..options()
        };
        let outcome = model
            .stream(
                request_with(model.profile(), 2, &history, opts),
                &Admission::default(),
                CancellationToken::new(),
            )
            .await
            .unwrap()
            .collect()
            .await;
        assert!(matches!(
            outcome.disposition,
            StreamDisposition::Completed(_)
        ));
        let sent = http_requests(&wire)[1].json();
        let items = sent["input"].as_array().unwrap();
        assert_eq!(items.len(), 2);
        for (item, (id, encrypted)) in items.iter().zip([
            ("rs_first", "first-encrypted"),
            ("rs_second", "second-encrypted"),
        ]) {
            assert_eq!(item["id"], id);
            assert_eq!(item["type"], "reasoning");
            assert_eq!(
                item["summary"],
                json!([{"type":"summary_text", "text":"identical text"}])
            );
            assert_eq!(item["encrypted_content"], encrypted);
        }
    }
}

#[tokio::test]
async fn truncated_native_json_waits_for_terminal_reason_and_usage() {
    let added = json!({"type":"response.output_item.added", "output_index":0, "item":{"id":"msg_json", "type":"message", "role":"assistant", "content":[], "status":"in_progress"}});
    let delta = json!({"type":"response.output_text.delta", "output_index":0, "content_index":0, "item_id":"msg_json", "delta":"{"});
    let done = json!({"type":"response.output_text.done", "output_index":0, "content_index":0, "item_id":"msg_json", "text":"{"});
    for reason in [
        FinishReason::OutputLimit,
        FinishReason::ContextExhausted,
        FinishReason::Failure,
    ] {
        let status = if reason == FinishReason::Failure {
            "failed"
        } else {
            "incomplete"
        };
        let mut end = json!({"type":format!("response.{status}"), "response":{"id":"resp_1", "status":status, "incomplete_details":{"reason":"max_output_tokens"}, "output":[{"id":"msg_json", "type":"message", "role":"assistant", "content":[{"type":"output_text", "text":"{"}], "status":"incomplete"}], "usage":{"input_tokens":24}}});
        if reason != FinishReason::OutputLimit {
            end["response"]["error"] = json!({"code":"context_length_exceeded"});
        }
        let wire = Wire::new([Action::sse(vec![
            sse(&created()),
            sse(&added),
            sse(&delta),
            sse(&done),
            sse(&end),
        ])])
        .await;
        let model = responses(&wire, "requested", ResponsesOptions::default());
        let req = request_with(
            model.profile(),
            1,
            &history(),
            ProjectionOptions {
                output: OutputRequirement::Native { schema: None },
                ..options()
            },
        );
        let outcome = model
            .stream(req, &Admission::default(), CancellationToken::new())
            .await
            .unwrap()
            .collect()
            .await;
        assert_eq!(outcome.evidence.usage.usage.counts.input_tokens, Some(24));
        match outcome.disposition {
            StreamDisposition::Completed(candidate) if reason != FinishReason::Failure => {
                assert_eq!(candidate.finish_reason, reason);
                assert_eq!(candidate.parts, [] as [ResponsePart; 0]);
            }
            StreamDisposition::Interrupted { failure, .. } if reason == FinishReason::Failure => {
                assert_eq!(failure.kind, ErrorKind::OutputOrLimit);
                assert_eq!(failure.code, "model_context_exhausted");
            }
            other => panic!("unexpected {other:?}"),
        }
    }
}

#[tokio::test]
async fn conversation_proof_is_consumed_once_and_renewal_sends_only_the_new_turn() {
    let wire = Wire::new([simple(), simple()]).await;
    let base = responses(&wire, "requested", ResponsesOptions::default());
    let opts = ProjectionOptions {
        settings: RequestSettings {
            conversation: Some("conv_mutable".into()),
            ..RequestSettings::default()
        },
        ..options()
    };
    let mut history = history();
    history
        .messages
        .push(request_message(vec![user_input("one", "U1")]));
    let req = request_with(base.profile(), 1, &history, opts.clone());
    let proof = base.confirm_explicit_prefix(&req.prepared, 0).unwrap();
    let bound = |proof| {
        responses(
            &wire,
            "requested",
            ResponsesOptions {
                retained_prefix: Some(proof),
                ..ResponsesOptions::default()
            },
        )
    };
    let model = bound(proof.clone());
    let admission = Admission::default();
    let first = model
        .stream(req, &admission, CancellationToken::new())
        .await
        .unwrap()
        .collect()
        .await;
    assert!(matches!(first.disposition, StreamDisposition::Completed(_)));
    history.messages.extend([
        accepted_response(
            "first",
            Some("resp_1"),
            vec![ResponsePart::Content(Content::Text("R1".into()))],
        ),
        request_message(vec![user_input("two", "U2")]),
    ]);
    for model in [model, bound(proof)] {
        let err = model
            .stream(
                request_with(model.profile(), 2, &history, opts.clone()),
                &admission,
                CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert_eq!(err.failure.code, "provider_conversation_proof_consumed");
        assert_eq!(
            err.evidence.unwrap().dispatch,
            DispatchEvidence::NotDispatched
        );
    }
    assert_eq!(wire.accepts(), 1);
    let req = request_with(base.profile(), 2, &history, opts);
    let updated = base.confirm_explicit_prefix(&req.prepared, 2).unwrap();
    let second = bound(updated)
        .stream(req, &admission, CancellationToken::new())
        .await
        .unwrap()
        .collect()
        .await;
    assert!(matches!(
        second.disposition,
        StreamDisposition::Completed(_)
    ));
    let sent = http_requests(&wire);
    for (request, text) in sent.iter().zip(["U1", "U2"]) {
        let body = request.json();
        assert_eq!(body["conversation"], "conv_mutable");
        assert_eq!(
            body["input"],
            json!([{"role":"user", "content":[{"type":"input_text", "text":text}]}])
        );
    }
    assert_eq!(sent.len(), 2);
}

#[tokio::test]
async fn conversation_claim_does_not_consume_the_proof_before_a_ws_handshake() {
    let wire = Wire::new([establish_unavailable(), simple()]).await;
    let base = responses(&wire, "requested", both(&wire));
    let opts = ProjectionOptions {
        settings: RequestSettings {
            conversation: Some("conv_empty".into()),
            ..RequestSettings::default()
        },
        ..options()
    };
    let mut req = request_with(base.profile(), 1, &history(), opts);
    let proof = base.confirm_explicit_prefix(&req.prepared, 0).unwrap();
    let model = responses(
        &wire,
        "requested",
        ResponsesOptions {
            retained_prefix: Some(proof),
            ..both(&wire)
        },
    );
    req.authorize_reuse = Some(Box::new(|_| true));
    let admission = Admission::default();
    let outcome = model
        .stream(req, &admission, CancellationToken::new())
        .await
        .unwrap()
        .collect()
        .await;
    assert!(matches!(
        outcome.disposition,
        StreamDisposition::Completed(_)
    ));
    assert_eq!(outcome.metadata.transport, Transport::Http);
    assert_eq!(admission.calls(), 1);
    let sent = http_requests(&wire);
    assert!(sent[0].line.starts_with("GET "));
    assert_eq!(sent[1].json()["conversation"], "conv_empty");
}

#[tokio::test]
async fn exact_item_trim_can_reuse_only_an_attested_empty_seed() {
    for predecessor in [false, true] {
        let wire = Wire::new([
            Action::json_error(400, &item_limit("input", Some(5))),
            simple(),
        ])
        .await;
        let base = responses(&wire, "requested", ResponsesOptions::default());
        let mut opts = overlay_options();
        let locator = if predecessor {
            opts.settings.predecessor = Some("empty".into());
            "previous_response_id"
        } else {
            opts.settings.conversation = Some("empty".into());
            "conversation"
        };
        let mut history = history();
        history
            .messages
            .push(request_message(vec![user_input("one", "keep user")]));
        let req = request_with(base.profile(), 1, &history, opts.clone());
        let prefix = base.confirm_explicit_prefix(&req.prepared, 0).unwrap();
        let model = RepairScenario::new(
            Arc::new(responses(
                &wire,
                "requested",
                ResponsesOptions {
                    retained_prefix: Some(prefix),
                    ..ResponsesOptions::default()
                },
            )),
            &projector(history.clone(), opts),
        );
        let admission = Admission::default();
        let outcome = model
            .stream(req, &admission, CancellationToken::new())
            .await
            .unwrap()
            .collect()
            .await;
        assert!(matches!(
            outcome.disposition,
            StreamDisposition::Completed(_)
        ));
        assert_eq!(outcome.metadata.call_id.as_str(), "call-1");
        assert_eq!(
            *admission.reasons.lock().unwrap(),
            [NewGenerationReason::Primary, NewGenerationReason::Trim]
        );
        let sent = http_requests(&wire);
        let before = sent[0].json();
        let after = sent[1].json();
        assert_eq!(before[locator], "empty");
        assert_eq!(after[locator], "empty");
        let mut expected = before["input"].as_array().unwrap().clone();
        assert_eq!(expected.remove(2)["content"][0]["text"], "old-last");
        assert_eq!(after["input"], json!(expected));
    }
}

#[tokio::test]
async fn edited_reasoning_cannot_replay_an_old_companion_or_drop_a_required_value() {
    let mut terminal = completed();
    terminal["response"]["output"] = json!([{
        "id":"rs_original", "type":"reasoning", "encrypted_content":"old-encrypted",
        "summary":[{"type":"summary_text", "text":"original summary"}]
    }]);
    let wire = Wire::new([Action::sse(vec![sse(&terminal)]), simple(), simple()]).await;
    let model = responses(
        &wire,
        "requested",
        ResponsesOptions {
            public_encrypted_reasoning: Some("visible".into()),
            ..ResponsesOptions::default()
        },
    );
    let first = model
        .stream(
            request(model.profile(), 1),
            &Admission::default(),
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .collect()
        .await;
    let StreamDisposition::Completed(candidate) = first.disposition else {
        panic!("{first:?}")
    };
    let opts = ProjectionOptions {
        replay: ReplayRequirements {
            response_origins: BTreeMap::from([(
                candidate.id.clone(),
                model.profile().route.origin.clone(),
            )]),
            ..ReplayRequirements::default()
        },
        ..options()
    };
    let prior = candidate.id.clone();
    for replace_summary in [true, false] {
        let mut parts = candidate.parts.clone();
        if replace_summary {
            let ResponsePart::Reasoning { text, .. } = &mut parts[0] else {
                unreachable!()
            };
            *text = "edited summary".into();
        } else {
            let ResponsePart::PublicEncryptedReasoning(part) = &mut parts[1] else {
                unreachable!()
            };
            part.encrypted_value = "replaced-encrypted".into();
        }
        let mut history = history();
        history
            .messages
            .push(accepted_response(prior.as_str(), None, parts));
        let outcome = model
            .stream(
                request_with(model.profile(), 2, &history, opts.clone()),
                &Admission::default(),
                CancellationToken::new(),
            )
            .await
            .unwrap()
            .collect()
            .await;
        let StreamDisposition::Completed(_) = outcome.disposition else {
            panic!("{outcome:?}");
        };
    }
    let sent = http_requests(&wire);
    for (request, expected) in sent[1..].iter().zip(["edited summary", "original summary"]) {
        assert_eq!(
            request.json()["input"],
            json!([{"role":"assistant", "content":[{"type":"output_text", "text":expected, "annotations":[]}]}])
        );
    }
    let mut history = history();
    history.messages.push(accepted_response(
        prior.as_str(),
        None,
        candidate.parts[..2].to_vec(),
    ));
    let mut opts = opts;
    opts.replay
        .required_parts
        .insert(prior, BTreeSet::from([1]));
    let err = model
        .stream(
            request_with(model.profile(), 3, &history, opts),
            &Admission::default(),
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(err.failure.code, "required_replay_unavailable");
    assert_eq!(
        err.evidence.unwrap().dispatch,
        DispatchEvidence::NotDispatched
    );
    assert_eq!(wire.accepts(), 3);
}

#[tokio::test]
async fn gateway_error_keeps_structured_native_usage_without_exposing_a_stream() {
    let gateway = json!({"error":{"code":"service_unavailable"},"response":{
        "id":"resp_gateway", "usage":{"input_tokens":9},
        "output":[{"type":"web_search_call", "id":"ws_gateway", "status":"completed"}]
    }});
    let wire = Wire::new([Action::json_error(504, &gateway)]).await;
    let model = responses(&wire, "requested", ResponsesOptions::default());
    let admission = Admission::default();
    let req = request(model.profile(), 1);
    let response_id = req.binding.response.clone();
    let err = model
        .stream(req, &admission, CancellationToken::new())
        .await
        .unwrap_err();
    assert_eq!(err.failure.code, "openai_gateway_uncertain");
    assert_eq!(err.rejection, None);
    let evidence = err.evidence.unwrap();
    assert_eq!(evidence.dispatch, DispatchEvidence::Possible);
    assert_eq!(evidence.usage.usage.counts.input_tokens, Some(9));
    assert_eq!(
        evidence.provider_response_id.as_deref(),
        Some("resp_gateway")
    );
    let [native] = evidence.native_effects.as_slice() else {
        panic!("{evidence:?}")
    };
    assert_eq!(
        native.key,
        CallKey {
            response_id,
            ordinal: 0
        }
    );
    assert!(native.result_observed);
    assert!(
        matches!(admission.log().as_slice(), [BudgetLog::Finished(_, disposition)] if matches!(&**disposition, BudgetDisposition::Reconcile(observed) if observed == evidence.as_ref()))
    );
}

#[tokio::test]
async fn gateway_error_scrubs_sensitive_headers_and_preserves_usage() {
    for (name, credential) in [
        ("api-key", "azure-key-fixture"),
        ("x-provider-credential", "custom-key-fixture"),
        ("authorization", "Basic non-bearer-fixture"),
    ] {
        let wire = Wire::new([Action::json_error(
            504,
            &json!({"response":{"id":credential,"usage":{"input_tokens":9}}}),
        )])
        .await;
        let model = OpenAiResponses::bind(
            profile("requested"),
            &wire.http("/gateway/responses"),
            ResponsesOptions::default(),
            &policy(),
            TransportLimits::default(),
            Arc::new(StaticApiKey::header(name, credential).unwrap()),
        )
        .unwrap();
        let admission = Admission::default();
        let err = model
            .stream(
                request(model.profile(), 1),
                &admission,
                CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert_eq!(err.failure.code, "openai_gateway_uncertain");
        assert!(!format!("{err:?}").contains(credential));
        let evidence = err.evidence.unwrap();
        assert_eq!(evidence.dispatch, DispatchEvidence::Possible);
        assert_eq!(evidence.provider_response_id, None);
        assert_eq!(evidence.usage.usage.counts.input_tokens, Some(9));
        let log = admission.log();
        let [BudgetLog::Finished(_, disposition)] = log.as_slice() else {
            panic!("expected exactly one budget finalization");
        };
        assert!(!format!("{disposition:?}").contains(credential));
        assert!(
            matches!(&**disposition, BudgetDisposition::Reconcile(observed) if observed == evidence.as_ref())
        );
        let traffic = http_requests(&wire);
        assert_eq!(traffic.len(), 1);
        assert!(
            traffic[0].headers[name] == [credential],
            "unexpected credential on the wire"
        );
    }
}

#[tokio::test]
async fn responses_ignores_progress_and_accepts_terminal_snapshot_extensions() {
    let item = json!({"id":"msg_1","type":"message","status":"completed","role":"assistant","content":[{"type":"output_text","text":"kept"}]});
    let mut final_item = item.clone();
    final_item["content"][0]["annotations"] = json!([]);
    final_item["content"][0]["logprobs"] = json!([]);
    let reasoning = json!({"id":"rs_1","type":"reasoning","summary":[{"type":"summary_text","text":"summary"}]});
    let mut final_reasoning = reasoning.clone();
    final_reasoning["content"] = json!([]);
    let mut queued = created();
    queued["type"] = json!("response.queued");
    queued["response"]["status"] = json!("queued");
    let mut end = completed();
    end["response"]["output"] = json!([final_item, final_reasoning]);
    let wire = Wire::new([Action::sse(vec![
        sse(&json!({"type":"response.queued"})),
        sse(&queued),
        sse(&created()),
        sse(&json!({"type":"keepalive"})),
        sse(&json!({"type":"response.output_text.annotation.added","annotation":{"type":"url_citation"}})),
        sse(&json!({"type":"response.image_generation_call.completed","output_index":2,"item_id":"img_1"})),
        sse(&json!({"type":"response.mcp_call.completed"})),
        sse(&json!({"type":"response.mcp_list_tools.completed"})),
        sse(&json!({"type":"response.code_interpreter_call.interpreting"})),
        sse(&json!({"type":"response.image_generation_call.generating"})),
        sse(&json!({"type":"response.output_item.done","output_index":0,"item":item})),
        sse(&json!({"type":"response.output_item.done","output_index":1,"item":reasoning})),
        sse(&end),
    ]), Action::sse(vec![sse(&created()), sse(&json!({"type":"future_delta","delta":"uninterpreted"}))])])
    .await;
    let model = responses(&wire, "requested", ResponsesOptions::default());
    let result = model
        .stream(
            request(model.profile(), 1),
            &Admission::default(),
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .collect()
        .await;
    let StreamDisposition::Completed(candidate) = result.disposition else {
        panic!("{result:?}");
    };
    assert!(
        matches!(&candidate.parts[..], [ResponsePart::Content(Content::Text(text)), ResponsePart::Reasoning { kind: ReasoningTextKind::Summary, text: summary, .. }] if text == "kept" && summary == "summary")
    );
    assert_eq!(result.evidence.native_effects, []);
    let outcome = model
        .stream(
            request(model.profile(), 1),
            &Admission::default(),
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .collect()
        .await;
    assert!(
        matches!(outcome.disposition, StreamDisposition::Interrupted { failure, .. } if failure.code == "openai_unknown_stream_event")
    );
}

#[tokio::test]
async fn only_unconsumed_http_429_and_503_qualify_as_availability_rejections() {
    let html = |status| Action::Http {
        status,
        headers: vec![("content-type".into(), "text/html".into())],
        chunks: vec!["<!DOCTYPE html><html>Unavailable</html>".into()],
    };
    let quota = json!({"error":{"code":429,"status":"RESOURCE_EXHAUSTED","details":[{"@type":"type.googleapis.com/google.rpc.QuotaFailure"}]}});
    let wire = Wire::new([
        Action::json_error(429, &json!({"error":{"code":null,"type":"rate_limit_error"}})),
        html(503),
        Action::json_error(429, &quota),
        html(502),
        html(504),
        Action::json_error(503, &json!({"error":{"code":null},"usage":{"input_tokens":3}})),
        Action::json_error(429, &json!({"error":{"code":null},"output":[{"type":"web_search_call","id":"search","status":"completed"}]})),
    ]).await;
    let model = responses(&wire, "requested", ResponsesOptions::default());
    for index in 0..7 {
        let admission = Admission::default();
        let result = model
            .stream(
                request(model.profile(), 1),
                &admission,
                CancellationToken::new(),
            )
            .await;
        if index < 3 {
            let error = result.unwrap_err();
            assert_eq!(error.failure.code, "openai_unavailable");
            assert_eq!(
                error.evidence.unwrap().dispatch,
                DispatchEvidence::NotDispatched
            );
        } else {
            let evidence = match result {
                Err(error) => *error.evidence.unwrap(),
                Ok(stream) => {
                    let outcome = stream.collect().await;
                    assert!(matches!(
                        outcome.disposition,
                        StreamDisposition::Interrupted { .. }
                    ));
                    outcome.evidence
                }
            };
            assert_ne!(evidence.dispatch, DispatchEvidence::NotDispatched);
            if index == 5 {
                assert_eq!(evidence.usage.usage.counts.input_tokens, Some(3));
            }
            if index == 6 {
                assert_eq!(evidence.native_effects.len(), 1);
            }
        }
    }
}

#[tokio::test]
async fn mislabeled_sse_and_bom_json_never_allow_availability_fallback() {
    let sse = "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"r\",\"usage\":{\"input_tokens\":3}}}\n\n";
    let bom = "\u{feff} {\"usage\":{\"input_tokens\":3}}";
    let cases = [(429, sse), (503, bom)];
    let primary = Wire::new(cases.map(|(status, body)| Action::Http {
        status,
        headers: vec![("content-type".into(), "text/plain".into())],
        chunks: vec![body.into()],
    }))
    .await;
    let alternate = Wire::new([simple()]).await;
    let fallback = FallbackScenario::new(
        Arc::new(responses(&primary, "primary", ResponsesOptions::default())),
        [Arc::new(responses(
            &alternate,
            "alternate",
            ResponsesOptions::default(),
        )) as Arc<dyn Model>],
        &projector(history(), options()),
    )
    .unwrap();
    for attempt in 1..=cases.len() {
        let admission = Admission::default();
        let error = fallback
            .stream(
                request(fallback.profile(), 1),
                &admission,
                CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert_ne!(
            error.evidence.unwrap().dispatch,
            DispatchEvidence::NotDispatched
        );
        assert_eq!(admission.calls(), 1);
        assert_eq!(http_requests(&primary).len(), attempt);
        assert_eq!(alternate.accepts(), 0);
    }
}

#[tokio::test]
async fn denied_dns_never_retries_or_falls_back_to_http_or_another_model() {
    let primary = Wire::new([]).await;
    let alternate = Wire::new([simple()]).await;
    let endpoint = primary
        .http("/gateway/responses")
        .replace("127.0.0.1", "localhost");
    let websocket_url = primary
        .ws("/gateway/responses")
        .replace("127.0.0.1", "localhost");
    let primary_model = OpenAiResponses::bind(
        profile("primary"),
        &endpoint,
        ResponsesOptions {
            websocket_url: Some(websocket_url),
            transport: ResponsesTransport::PreferWsAllowHttp,
            ..ResponsesOptions::default()
        },
        &EndpointPolicy {
            allow_loopback_cleartext: true,
            ..EndpointPolicy::default()
        },
        TransportLimits::default(),
        auth(),
    )
    .unwrap();
    let fallback = FallbackScenario::new(
        Arc::new(primary_model),
        [Arc::new(responses(
            &alternate,
            "alternate",
            ResponsesOptions::default(),
        )) as Arc<dyn Model>],
        &projector(history(), options()),
    )
    .unwrap();
    let admission = Admission::default();
    let result = fallback
        .stream(
            request(fallback.profile(), 1),
            &admission,
            CancellationToken::new(),
        )
        .await;
    let Err(error) = result else {
        panic!("private DNS answer reached model dispatch");
    };
    assert_eq!(error.failure.code, "address_denied");
    assert_eq!(
        error.evidence.unwrap().dispatch,
        DispatchEvidence::NotDispatched
    );
    assert!(error.reuse.is_none());
    assert!(error.failure.retry_hint.is_none());
    assert_eq!(admission.calls(), 1);
    assert_eq!(primary.accepts(), 0);
    assert_eq!(alternate.accepts(), 0);
}

#[tokio::test]
async fn permanent_openai_error_types_never_trigger_availability_fallback() {
    let primary = Wire::new([
        Action::json_error(429, &json!({"error":{"type":"insufficient_quota","code":null}})),
        Action::json_error(429, &json!({"error":{"type":"billing_not_active","code":"unknown-vendor-code"}})),
        Action::sse(vec![sse(&json!({"type":"error","error":{"type":"insufficient_quota","code":"rate_limit_exceeded"}}))]),
        Action::json_error(429, &json!({"error":{"type":"rate_limit_error","code":null}})),
    ]).await;
    let alternate = Wire::new([simple()]).await;
    let fallback = FallbackScenario::new(
        Arc::new(responses(&primary, "primary", ResponsesOptions::default())),
        [Arc::new(responses(
            &alternate,
            "alternate",
            ResponsesOptions::default(),
        )) as Arc<dyn Model>],
        &projector(history(), options()),
    )
    .unwrap();
    for (index, expected) in [
        PrimaryFailureCause::http(429, FailureKind::Quota),
        PrimaryFailureCause::http(429, FailureKind::Billing),
        PrimaryFailureCause::new(FailureKind::Quota),
    ]
    .into_iter()
    .enumerate()
    {
        let admission = Admission::default();
        let result = fallback
            .stream(
                request(fallback.profile(), 1),
                &admission,
                CancellationToken::new(),
            )
            .await;
        let cause = match result {
            Err(error) => error.cause,
            Ok(stream) => {
                assert_eq!(index, 2);
                let outcome = stream.collect().await;
                assert!(matches!(
                    outcome.disposition,
                    StreamDisposition::Interrupted { .. }
                ));
                outcome.cause
            }
        };
        assert_eq!(cause, Some(expected));
        assert_eq!(admission.calls(), 1);
        assert_eq!(primary.accepts(), index + 1);
        assert_eq!(alternate.accepts(), 0);
    }
    let admission = Admission::default();
    let outcome = fallback
        .stream(
            request(fallback.profile(), 1),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .collect()
        .await;
    assert!(matches!(
        outcome.disposition,
        StreamDisposition::Completed(_)
    ));
    assert_eq!(admission.calls(), 2);
    assert_eq!(primary.accepts(), 4);
    assert_eq!(alternate.accepts(), 1);
}

#[tokio::test]
async fn responses_failed_frame_exposes_only_safe_interruption_to_the_consumer() {
    let wire = Wire::new([Action::sse(vec![sse(&created()), sse(&json!({"type":"response.failed","response":{"id":"resp_1","error":{"code":"server_error","message":"private provider diagnosis"}}}))])]).await;
    let model = responses(&wire, "requested", ResponsesOptions::default());
    let admission = Admission::default();
    let mut stream = model
        .stream(
            request(model.profile(), 1),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let mut interrupted = false;
    while let Some(event) = stream.next().await {
        if let ModelStreamEvent::Interrupted(failure) = event {
            assert!(!format!("{failure:?}").contains("private provider diagnosis"));
            interrupted = true;
        }
    }
    assert!(interrupted);
    assert_eq!(
        stream.collect().await.cause,
        Some(PrimaryFailureCause::new(FailureKind::Availability))
    );
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "exercise an interrupted wire stream, wrong endpoint and exact resume from one checkpoint"
)]
async fn background_retrieve_continues_the_open_part_without_a_second_admission() {
    let first = [
        created(),
        json!({"type":"response.output_item.added","output_index":0,"item":{"type":"message","id":"m","role":"assistant","status":"in_progress","content":[]}}),
        json!({"type":"response.output_text.delta","output_index":0,"item_id":"m","content_index":0,"delta":"hel"}),
    ];
    let mut terminal = completed();
    let item = json!({"id":"m","type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":"hello"}]});
    terminal["response"]["output"] = json!([item]);
    let sequence = |start, frames: Vec<Value>| {
        frames
            .into_iter()
            .enumerate()
            .map(move |(offset, mut value)| {
                value["sequence_number"] = json!(start + offset);
                sse(&value)
            })
    };
    let wire = Wire::new([
        Action::sse(sequence(0, first.to_vec()).chain([sse(&json!({"type":"keepalive","sequence_number":100})), Segment::Disconnect]).collect()),
        Action::sse(std::iter::once(sse(&json!({"type":"keepalive","sequence_number":0}))).chain(sequence(3, vec![json!({"type":"response.output_text.delta","output_index":0,"item_id":"m","content_index":0,"delta":"lo"}), terminal])).collect()),
    ]).await;
    let route = profile("requested");
    let authorized = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen = authorized.clone();
    let model = OpenAiResponses::bind(
        route,
        &wire.http("/gateway/responses"),
        ResponsesOptions {
            background: true,
            ..ResponsesOptions::default()
        },
        &policy(),
        TransportLimits::default(),
        Arc::new(CallbackAuth::new(move |target, _| {
            seen.lock().unwrap().push(target.url().to_owned());
            Box::pin(async move {
                ScopedHeaders::for_target(
                    target,
                    [("authorization", "Bearer [REDACTED]")],
                    "scope-account".into(),
                    "bound".into(),
                )
            })
        })),
    )
    .unwrap();
    let admission = Admission::default();
    let first = model
        .stream(
            request(model.profile(), 0),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .collect()
        .await;
    let StreamDisposition::Suspended(checkpoint) = first.disposition else {
        panic!("{first:?}");
    };
    assert_eq!(checkpoint.requirements().predecessor, "resp_1");
    let persisted = serde_json::to_vec(&checkpoint).unwrap();
    let wrong_endpoint = Wire::new([]).await;
    let wrong_model = responses(
        &wrong_endpoint,
        "requested",
        ResponsesOptions {
            background: true,
            ..ResponsesOptions::default()
        },
    );
    let wrong_admission = Admission::default();
    let wrong_request = common::resume(
        request(wrong_model.profile(), 0),
        serde_json::from_slice(&persisted).unwrap(),
        &wrong_admission,
    );
    let rejected = wrong_model
        .stream(wrong_request, &wrong_admission, CancellationToken::new())
        .await
        .unwrap_err();
    assert_eq!(rejected.failure.code, "openai_invalid_resume_state");
    assert_eq!(wrong_endpoint.accepts(), 0);
    assert_eq!(wrong_admission.calls(), 0);
    let next = common::resume(
        request(model.profile(), 0),
        serde_json::from_slice(&persisted).unwrap(),
        &admission,
    );
    let result = model
        .stream(next, &admission, CancellationToken::new())
        .await
        .unwrap()
        .collect()
        .await;
    let StreamDisposition::Completed(answer) = result.disposition else {
        panic!("{result:?}");
    };
    assert_eq!(
        answer.parts,
        [ResponsePart::Content(Content::Text("hello".into()))]
    );
    assert_eq!(first.metadata.call_id, result.metadata.call_id);
    assert_eq!(result.evidence.request_count(), 1);
    assert_eq!(admission.calls(), 1);
    let traffic = http_requests(&wire);
    assert_eq!(traffic[0].json()["background"], true);
    assert_eq!(traffic[0].json()["store"], true);
    assert_eq!(
        traffic[1].line,
        "GET /gateway/responses/resp_1?stream=true&starting_after=2 HTTP/1.1"
    );
    assert_eq!(traffic[1].body, [] as [u8; 0]);
    assert_eq!(
        authorized.lock().unwrap()[1],
        wire.http("/gateway/responses/resp_1?stream=true&starting_after=2")
    );
}

#[tokio::test]
async fn raw_reasoning_tracks_summary_independently_and_detects_terminal_conflicts() {
    let item = json!({"type":"reasoning","id":"r","summary":[{"type":"summary_text","text":"summary"}],"content":[{"type":"reasoning_text","text":"raw"}]});
    let frames = |conflict| {
        let mut terminal = completed();
        terminal["response"]["output"] = json!([item]);
        if conflict {
            terminal["response"]["output"][0]["content"][0]["text"] = "changed".into();
        }
        Action::sse([
            created(),
            json!({"type":"response.output_item.added","output_index":0,"item":{"type":"reasoning","id":"r","summary":[],"content":[]}}),
            json!({"type":"response.reasoning_text.delta","output_index":0,"item_id":"r","content_index":0,"delta":"raw"}),
            json!({"type":"response.reasoning_summary_text.delta","output_index":0,"item_id":"r","summary_index":0,"delta":"summary"}),
            json!({"type":"response.reasoning_text.done","output_index":0,"item_id":"r","content_index":0,"text":"raw"}),
            json!({"type":"response.output_item.done","output_index":0,"item":item}),
            terminal,
        ].iter().map(sse).collect())
    };
    let wire = Wire::new([frames(false), frames(true)]).await;
    let model = responses(&wire, "requested", ResponsesOptions::default());
    let admission = Admission::default();
    let success = model
        .stream(
            request(model.profile(), 0),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .collect()
        .await;
    let StreamDisposition::Completed(answer) = success.disposition else {
        panic!("{success:?}");
    };
    assert!(answer.parts.iter().any(|part| matches!(part, ResponsePart::Reasoning { kind: ReasoningTextKind::Raw, text, .. } if text == "raw")));
    assert!(answer.parts.iter().any(|part| matches!(part, ResponsePart::Reasoning { kind: ReasoningTextKind::Summary, text, .. } if text == "summary")));
    let failed = model
        .stream(
            request(model.profile(), 1),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .collect()
        .await;
    assert!(
        matches!(failed.disposition, StreamDisposition::Interrupted { failure, .. } if failure.code == "openai_conflicting_item_snapshot")
    );
}

#[tokio::test]
async fn malformed_native_json_is_a_candidate_only_after_successful_completion() {
    let item = json!({"type":"message","id":"m","role":"assistant","status":"completed","content":[{"type":"output_text","text":"{"}]});
    let mut end = completed();
    end["response"]["output"] = json!([item]);
    let frames = vec![
        sse(&created()),
        sse(&json!({"type":"response.output_item.done","output_index":0,"item":item})),
    ];
    let mut clean = frames
        .iter()
        .map(|frame| match frame {
            Segment::Data(data) => Segment::Data(data.clone()),
            _ => unreachable!(),
        })
        .collect::<Vec<_>>();
    clean.push(sse(&end));
    let wire = Wire::new([Action::sse(clean), Action::sse(frames)]).await;
    let model = responses(&wire, "requested", ResponsesOptions::default());
    let admission = Admission::default();
    for index in 0..2 {
        let opts = ProjectionOptions {
            output: OutputRequirement::Native {
                schema: Some(json!({"type":"object"})),
            },
            ..options()
        };
        let outcome = model
            .stream(
                request_with(model.profile(), index, &history(), opts),
                &admission,
                CancellationToken::new(),
            )
            .await
            .unwrap()
            .collect()
            .await;
        match outcome.disposition {
            StreamDisposition::Completed(answer) if index == 0 => {
                assert!(answer.invalid_structured_output);
                assert_eq!(
                    answer.parts,
                    [ResponsePart::Content(Content::Text("{".into()))]
                );
            }
            StreamDisposition::Interrupted { .. } if index == 1 => (),
            _ => panic!("{outcome:?}"),
        }
    }
}

#[tokio::test]
async fn hosted_search_and_mcp_list_replay_the_exact_server_items_once() {
    let output = json!([
        {"type":"tool_search_call","execution":"server","call_id":null,"status":"completed","arguments":{"paths":["crm"]}},
        {"type":"tool_search_output","execution":"server","call_id":null,"status":"completed","tools":[]},
        {"type":"mcp_list_tools","id":"list1","server_label":"files","tools":[]}
    ]);
    let mut end = completed();
    end["response"]["output"] = output.clone();
    let mut frames = vec![sse(&created())];
    for (i, item) in output.as_array().unwrap().iter().enumerate() {
        frames.push(sse(
            &json!({"type":"response.output_item.done","output_index":i,"item":item}),
        ));
    }
    frames.push(sse(&end));
    let wire = Wire::new([Action::sse(frames), simple()]).await;
    let mut profile = profile("requested");
    profile.capabilities.native_tool_kinds = Some(["tool_search".into(), "mcp".into()].into());
    let model = OpenAiResponses::bind(
        profile,
        &wire.http("/gateway/responses"),
        ResponsesOptions::default(),
        &policy(),
        TransportLimits::default(),
        auth(),
    )
    .unwrap();
    let result = model
        .stream(
            request(model.profile(), 1),
            &Admission::default(),
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .collect()
        .await;
    let StreamDisposition::Completed(candidate) = result.disposition else {
        panic!("incomplete response")
    };
    assert_eq!(result.evidence.native_effects.len(), 2);
    assert!(
        result
            .evidence
            .native_effects
            .iter()
            .all(|effect| effect.result_observed)
    );
    let [
        ResponsePart::NativeToolCall(call),
        ResponsePart::NativeToolResult(reply),
        ResponsePart::NativeToolCall(list),
        ResponsePart::NativeToolResult(_),
    ] = candidate.parts.as_slice()
    else {
        panic!("missing native pairs")
    };
    assert_eq!(call.key, reply.call_key);
    assert_eq!(reply.payload, output[1]);
    assert_eq!(list.kind, "mcp");
    let mut history = history();
    history.messages.push(accepted_response(
        candidate.id.as_str(),
        Some("resp_1"),
        candidate.parts,
    ));
    let opts = ProjectionOptions {
        replay: ReplayRequirements {
            response_origins: BTreeMap::from([(
                candidate.id,
                model.profile().route.origin.clone(),
            )]),
            ..Default::default()
        },
        ..options()
    };
    let outcome = model
        .stream(
            request_with(model.profile(), 2, &history, opts),
            &Admission::default(),
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .collect()
        .await;
    assert!(matches!(
        outcome.disposition,
        StreamDisposition::Completed(_)
    ));
    assert_eq!(http_requests(&wire)[1].json()["input"], output);
}

#[tokio::test]
async fn responses_versioned_web_search_is_scoped_and_client_search_never_dispatches() {
    let wire = Wire::new([simple()]).await;
    let mut profile = profile("requested");
    profile.capabilities.native_tool_kinds = Some(
        [
            "web_search_preview".into(),
            "tool_search".into(),
            "mcp".into(),
        ]
        .into(),
    );
    let model = OpenAiResponses::bind(
        profile,
        &wire.http("/gateway/responses"),
        ResponsesOptions::default(),
        &policy(),
        TransportLimits::default(),
        auth(),
    )
    .unwrap();
    assert!(
        model
            .profile()
            .matches_native_kind("web_search_preview", "web_search")
    );
    assert!(
        !model
            .profile()
            .matches_native_kind("code_execution_20250522", "code_execution")
    );
    for (kind, config) in [
        ("tool_search", json!({"execution":"client"})),
        ("mcp", json!({"require_approval":"always"})),
    ] {
        let mut plan = options();
        plan.tools.push(ToolDefinition::Native {
            name: kind.into(),
            kind: kind.into(),
            options: config,
        });
        let admission = Admission::default();
        assert!(
            model
                .stream(
                    request_with(model.profile(), 1, &history(), plan),
                    &admission,
                    CancellationToken::new()
                )
                .await
                .is_err()
        );
        assert_eq!(http_requests(&wire).len(), 0);
    }
    let mut plan = options();
    plan.tools.push(ToolDefinition::Native {
        name: "web_search_preview".into(),
        kind: "web_search_preview".into(),
        options: json!({}),
    });
    let outcome = model
        .stream(
            request_with(model.profile(), 2, &history(), plan),
            &Admission::default(),
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .collect()
        .await;
    assert!(matches!(
        outcome.disposition,
        StreamDisposition::Completed(_)
    ));
    assert_eq!(
        http_requests(&wire)[0].json()["tools"][0]["type"],
        "web_search_preview"
    );
}
