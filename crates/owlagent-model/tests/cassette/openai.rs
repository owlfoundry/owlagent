use crate::common::recovery::{FallbackScenario, FreshPlan, GenerationProjector, RepairScenario};
use std::{collections::BTreeSet, sync::Arc};

use owlagent_core::{
    Annotations, CallArguments, CallDisposition, CallKey, CanonicalHistory, Content, InputId,
    InputKey, InputSource, Message, ModelRequest, ModelResponse, ProviderOrigin, RequestPart,
    ResponseId, ResponsePart, ResponseStatus, ToolCallPart, ToolReturnPart,
};
use owlagent_model::{
    BudgetDisposition, CancellationToken, EstablishError, GenerationBinding, GenerationLimits,
    InstructionOverlay, Model, ModelCapabilities, ModelProfile, ModelRoute, ModelStreamOutcome,
    NewGenerationReason, ProjectionOptions, ResponseCandidate, StreamDisposition, Support,
    ToolDefinition, TransientInstruction, Transport,
    adapters::{
        StaticApiKey,
        openai::{
            ChatCompletionsOptions, OpenAiChatCompletions, OpenAiResponses, ResponsesOptions,
            ResponsesTransport,
        },
    },
    prepare,
};
use serde_json::json;

use super::{
    common::{Admission, BudgetLog, history, options, request_with},
    replay::{Replay, limits},
    schema::KEY,
    snapshots::{self, TurnSnapshot},
};

pub fn profile(adapter: &str, family: &str, name: &str, role: &str) -> ModelProfile {
    ModelProfile {
        route: ModelRoute {
            model_id: name.into(),
            scope: "fixture".into(),
            dialect: family.into(),
            origin: ProviderOrigin {
                adapter: adapter.into(),
                api_family: family.into(),
                endpoint_or_deployment: "fixture".into(),
                account: Some("fixture".into()),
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
            parallel_tools: Support::Yes,
            native_json_schema: Support::Yes,
            native_json_object: Support::Yes,
            media_bytes: Support::Yes,
            image_mime: Some(BTreeSet::from(["image/png".into()])),
            thinking_control: Support::Yes,
            reasoning_replay: Support::Yes,
            output_limit: Some(2048),
            ..ModelCapabilities::default()
        },
    }
}

pub fn tool(name: &str) -> ToolDefinition {
    ToolDefinition::Function {
        name: name.into(),
        input_schema: json!({"type":"object","properties":{"n":{"type":"integer"}}}),
        description: None,
        strict: owlagent_model::Strictness::Auto,
        defer_loading: false,
    }
}

pub fn message(parts: Vec<RequestPart>) -> Message {
    Message::Request(ModelRequest {
        parts,
        annotations: Annotations::new(),
    })
}

pub fn user(id: &str, content: Vec<Content>) -> Message {
    message(vec![RequestPart::UserInput {
        input: InputKey {
            source: InputSource::new("user"),
            input_id: InputId::new(id),
        },
        content,
        annotations: Annotations::new(),
    }])
}

pub fn dialog() -> CanonicalHistory {
    let mut h = history();
    h.messages.push(user(
        "one",
        vec![Content::Text("Look up the fixture.".into())],
    ));
    h
}

pub fn accepted(id: ResponseId, provider_id: Option<String>, parts: Vec<ResponsePart>) -> Message {
    Message::Response(ModelResponse {
        id,
        provider_response_id: provider_id,
        status: ResponseStatus::Accepted,
        parts,
        annotations: Annotations::new(),
    })
}

pub fn returns(parts: &[ResponsePart]) -> Message {
    message(
        parts
            .iter()
            .filter_map(|part| {
                let ResponsePart::ToolCall(call) = part else {
                    return None;
                };
                Some(RequestPart::ToolReturn(ToolReturnPart {
                    call: call.key.clone(),
                    disposition: CallDisposition::Returned,
                    content: vec![Content::Structured {
                        role: "tool".into(),
                        value: json!({"result":call.key.ordinal + 1}),
                    }],
                    annotations: Annotations::new(),
                }))
            })
            .collect(),
    )
}

pub fn candidate(outcome: &ModelStreamOutcome) -> &ResponseCandidate {
    let StreamDisposition::Completed(candidate) = &outcome.disposition else {
        panic!("expected completion: {:?}", outcome.cause);
    };
    candidate
}

pub async fn run(
    model: &dyn Model,
    n: u32,
    history: &CanonicalHistory,
    plan: ProjectionOptions,
    admission: &Admission,
) -> Result<(ModelStreamOutcome, TurnSnapshot), EstablishError> {
    let stream = model
        .stream(
            request_with(model.profile(), n, history, plan),
            admission,
            CancellationToken::new(),
        )
        .await?;
    Ok(snapshots::drain(stream).await)
}

pub fn settled(admission: &Admission, n: usize) {
    assert_eq!(admission.calls(), n as u64);
    let log = admission.log();
    assert_eq!(log.len(), n);
    assert!(log.iter().all(|item| matches!(item, BudgetLog::Finished(_, disposition) if matches!(disposition.as_ref(), BudgetDisposition::Settle(e) if e.request_count() == 1))));
}

fn responses(wire: &Replay, model: &str, opts: ResponsesOptions) -> OpenAiResponses {
    OpenAiResponses::bind(
        profile("openai", "responses", model, "developer"),
        &wire.http("/v1/responses"),
        opts,
        &wire.policy(),
        limits(),
        Arc::new(StaticApiKey::new(KEY).unwrap().with_account("fixture")),
    )
    .unwrap()
}

pub fn chat(
    url: &str,
    policy: &owlagent_model::adapters::EndpointPolicy,
    model: &str,
) -> OpenAiChatCompletions {
    OpenAiChatCompletions::bind(
        profile("openai", "chat", model, "developer"),
        url,
        ChatCompletionsOptions::default(),
        policy,
        limits(),
        Arc::new(StaticApiKey::new(KEY).unwrap().with_account("fixture")),
    )
    .unwrap()
}

pub async fn text_cache(case: &str) {
    let cassette = super::load(case);
    let cache_sites = snapshots::cache_sites(&cassette);
    let wire = Replay::start(cassette).await;
    let model = responses(
        &wire,
        "gpt-fixture",
        ResponsesOptions {
            prompt_cache_key: owlagent_model::adapters::openai::PromptCacheKeyPolicy::Auto,
            ..ResponsesOptions::default()
        },
    );
    let mut history = dialog();
    let admission = Admission::default();
    let plan = |dynamic| {
        let mut plan = options();
        plan.instructions = vec![
            TransientInstruction::text("Stable prefix."),
            TransientInstruction::dynamic(dynamic),
        ];
        plan.settings.prompt_cache_key = Some("fixture-cache-key".into());
        plan
    };
    let (first, first_snap) = run(&model, 1, &history, plan("Local hint A."), &admission)
        .await
        .unwrap();
    let first = candidate(&first);
    history.messages.push(accepted(
        first.id.clone(),
        first.metadata.provider_response_id.clone(),
        first.parts.clone(),
    ));
    history.messages.push(user(
        "two",
        vec![Content::Text("Continue the fixture.".into())],
    ));
    let (second, second_snap) = run(&model, 2, &history, plan("Local hint B."), &admission)
        .await
        .unwrap();
    assert_eq!(first.usage.counts.cache_read_tokens, Some(0));
    assert_eq!(candidate(&second).usage.counts.cache_read_tokens, Some(12));
    settled(&admission, 2);
    assert_eq!(wire.finish().await.unwrap(), 2);
    insta::assert_json_snapshot!(
        "responses_text_cache",
        json!({"cache_sites":cache_sites,"turns":[first_snap,second_snap]})
    );
}

pub async fn ws_tool(case: &str) {
    let wire = super::replay(case).await;
    let opts = ResponsesOptions {
        websocket_url: Some(wire.ws("/v1/responses")),
        transport: ResponsesTransport::PreferWsAllowHttp,
        ..ResponsesOptions::default()
    };
    let base = responses(&wire, "gpt-fixture", opts.clone());
    let h = dialog();
    let mut plan = options();
    plan.tools = vec![tool("lookup")];
    plan.settings.transport = Some(Transport::WebSocket);
    let mut h2 = h.clone();
    let first_id = ResponseId::new("response-1");
    let known = ResponsePart::ToolCall(ToolCallPart {
        key: CallKey {
            response_id: first_id.clone(),
            ordinal: 0,
        },
        provider_call_id: Some("call_fixture".into()),
        tool_name: "lookup".into(),
        arguments: Some(CallArguments::Json(json!({"n":1}))),
        annotations: Annotations::new(),
    });
    h2.messages.push(accepted(
        first_id.clone(),
        Some("resp_ws_1".into()),
        vec![known.clone()],
    ));
    h2.messages.push(returns(std::slice::from_ref(&known)));
    let mut plan2 = plan.clone();
    plan2
        .replay
        .response_origins
        .insert(first_id, base.profile().route.origin.clone());
    let prepared = prepare(&h2, base.profile(), plan2.clone()).unwrap();
    let proof = base
        .confirm_retained_prefix(&prepared, "resp_ws_1", 2)
        .unwrap();
    let model = responses(
        &wire,
        "gpt-fixture",
        ResponsesOptions {
            retained_prefix: Some(proof),
            ..opts
        },
    );
    let admission = Admission::default();
    let (first, first_snap) = run(&model, 1, &h, plan, &admission).await.unwrap();
    let first = candidate(&first);
    assert_eq!(first.provider_response_id(), Some("resp_ws_1"));
    assert_eq!(first.parts, [known]);
    let (second, second_snap) = run(&model, 2, &h2, plan2, &admission).await.unwrap();
    assert_eq!(candidate(&second).metadata.transport, Transport::WebSocket);
    settled(&admission, 2);
    drop(model);
    assert_eq!(wire.finish().await.unwrap(), 1);
    insta::assert_json_snapshot!("responses_ws_tool", [first_snap, second_snap]);
}

async fn chat_tail(case: &str, cut: bool) -> TurnSnapshot {
    let wire = super::replay(case).await;
    let model = chat(
        &wire.http("/openai/deployments/fixture/chat/completions"),
        &wire.policy(),
        "gpt-fixture",
    );
    let mut plan = options();
    plan.tools = vec![tool("first"), tool("second")];
    let admission = Admission::default();
    let (result, view) = run(&model, 1, &dialog(), plan, &admission).await.unwrap();
    assert_eq!(result.evidence.usage.usage.counts.output_tokens, Some(8));
    if cut {
        assert!(matches!(
            result.disposition,
            StreamDisposition::Interrupted { .. }
        ));
        assert_eq!(admission.calls(), 1);
        assert!(
            matches!(admission.log().as_slice(), [BudgetLog::Finished(_, disposition)] if matches!(disposition.as_ref(), BudgetDisposition::Reconcile(e) if e.request_count() == 1))
        );
    } else {
        settled(&admission, 1);
        let names = candidate(&result)
            .parts
            .iter()
            .filter_map(|part| match part {
                ResponsePart::ToolCall(call) => Some(call.tool_name.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(names, ["first", "second"]);
    }
    assert_eq!(wire.finish().await.unwrap(), 1);
    view
}

pub async fn tool_tail(case: &str) {
    insta::assert_json_snapshot!("chat_tool_tail", chat_tail(case, false).await);
}

pub async fn cut(case: &str) {
    insta::assert_json_snapshot!("chat_cut", chat_tail(case, true).await);
}

fn projector(
    history: CanonicalHistory,
    options: ProjectionOptions,
) -> Arc<dyn GenerationProjector> {
    Arc::new(
        move |original: &GenerationBinding, profile: &ModelProfile, _| {
            Ok(FreshPlan {
                prepared: prepare(&history, profile, options.clone())?,
                binding: GenerationBinding {
                    route: profile.route.clone(),
                    ..original.clone()
                },
                limits: GenerationLimits::default(),
                authorize_reuse: None,
            })
        },
    )
}

fn fresh_after_unused(admission: &Admission, reason: NewGenerationReason) {
    assert_eq!(admission.calls(), 2);
    assert_eq!(
        *admission.reasons.lock().unwrap(),
        [NewGenerationReason::Primary, reason]
    );
    assert!(
        matches!(admission.log().as_slice(), [BudgetLog::Finished(_, unused), BudgetLog::Finished(_, settled)] if **unused == BudgetDisposition::ReleaseUnused && matches!(settled.as_ref(), BudgetDisposition::Settle(_)))
    );
}

pub async fn rate_limit(case: &str) {
    let wire = super::replay(case).await;
    let primary = Arc::new(responses(&wire, "gpt-primary", ResponsesOptions::default()));
    let fallback = FallbackScenario::new(
        primary.clone(),
        [Arc::new(responses(
            &wire,
            "gpt-alternate",
            ResponsesOptions::default(),
        )) as Arc<dyn Model>],
        &projector(dialog(), options()),
    )
    .unwrap();
    // Inspect the positive rejection separately before exercising the fallback policy.
    let inspect = Admission::default();
    let available = run(primary.as_ref(), 1, &dialog(), options(), &inspect)
        .await
        .err()
        .unwrap();
    let used = Admission::default();
    let (success, snap) = run(&fallback, 2, &dialog(), options(), &used)
        .await
        .unwrap();
    assert_eq!(success.metadata.selected_id, "gpt-alternate");
    fresh_after_unused(&used, NewGenerationReason::Fallback);
    let blocked = Admission::default();
    let quota = run(&fallback, 3, &dialog(), options(), &blocked)
        .await
        .err()
        .unwrap();
    assert_eq!(blocked.calls(), 1);
    let ambiguous = Admission::default();
    let unknown = run(&fallback, 4, &dialog(), options(), &ambiguous)
        .await
        .err()
        .unwrap();
    assert_eq!(ambiguous.calls(), 1);
    for rejected in [&blocked, &ambiguous] {
        assert!(
            matches!(rejected.log().as_slice(), [BudgetLog::Finished(_, disposition)] if matches!(disposition.as_ref(), BudgetDisposition::Reconcile(e) if e.request_count() == 1))
        );
    }
    assert_eq!(wire.finish().await.unwrap(), 5);
    insta::assert_json_snapshot!(
        "responses_rate_limit",
        json!({"available":snapshots::error(&available),"fallback":snap,"quota":snapshots::error(&quota),"ambiguous":snapshots::error(&unknown)})
    );
}

pub async fn input_limit(case: &str) {
    let wire = super::replay(case).await;
    let model = Arc::new(responses(&wire, "gpt-fixture", ResponsesOptions::default()));
    let h = dialog();
    let mut plan = options();
    plan.instructions = ["Required.", "Stale overlay.", "Later stale overlay."]
        .map(|text| TransientInstruction::text(text).with_role("developer"))
        .to_vec();
    plan.overlays.insert(
        1,
        InstructionOverlay {
            stale: true,
            replaceable: true,
            priority: 0,
        },
    );
    plan.overlays.insert(
        2,
        InstructionOverlay {
            stale: true,
            replaceable: true,
            priority: 1,
        },
    );
    let inspect = Admission::default();
    let exact = run(model.as_ref(), 1, &h, plan.clone(), &inspect)
        .await
        .err()
        .unwrap();
    let wrapped = RepairScenario::new(model, &projector(h.clone(), plan.clone()));
    let admission = Admission::default();
    let (_, snap) = run(&wrapped, 2, &h, plan.clone(), &admission)
        .await
        .unwrap();
    fresh_after_unused(&admission, NewGenerationReason::Trim);
    let twice = Admission::default();
    let exhausted = run(&wrapped, 3, &h, plan, &twice).await.err().unwrap();
    assert_eq!(twice.calls(), 2);
    assert_eq!(
        *twice.reasons.lock().unwrap(),
        [NewGenerationReason::Primary, NewGenerationReason::Trim]
    );
    assert!(
        matches!(twice.log().as_slice(), [BudgetLog::Finished(_, a), BudgetLog::Finished(_, b)] if **a == BudgetDisposition::ReleaseUnused && **b == BudgetDisposition::ReleaseUnused)
    );
    assert_eq!(wire.finish().await.unwrap(), 5);
    insta::assert_json_snapshot!(
        "responses_input_limit",
        json!({"rejection":snapshots::error(&exact),"repaired":snap,"repair_exhausted":snapshots::error(&exhausted)})
    );
}
