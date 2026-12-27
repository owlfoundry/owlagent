use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use owlagent_core::{
    CallBatch, CallDisposition, Content, ErrorKind, InputId, InputKey, InputSource, Message,
    OutputSettlement, RequestPart, RetryHint, SafeFailure, validate_batch_for_request,
};
use owlagent_harness::{
    Agent, AgentBuilder, RunInput, RunResult,
    composition::{OutputCandidate, OutputContract, OutputSchema},
    run::{RunDisposition, RunOverrides},
    testing::{TestExecution, TestHost},
    tools::{PermissionMode, Tool, ToolDeclaration, ToolGroup},
};
use owlagent_model::{
    FinishReason, NewGenerationReason, PartKind, PartValue, ProviderEvent, Strictness,
    ToolDefinition,
    testing::{ScriptedModel, Step},
};
use serde_json::{Value, json};

#[path = "tools/batch.rs"]
mod batch;
#[cfg(feature = "codeact")]
#[path = "tools/codeact.rs"]
mod codeact;
#[path = "tools/deferred.rs"]
mod deferred;
#[path = "tools/effects.rs"]
mod effects;
#[path = "common/feedback.rs"]
mod feedback;
#[path = "tools/hooks.rs"]
mod hooks;
#[cfg(all(feature = "mcp", unix))]
#[path = "tools/mcp.rs"]
mod mcp;
#[path = "tools/objects.rs"]
mod objects;
#[path = "tools/review.rs"]
mod review;
#[path = "tools/sdk.rs"]
mod sdk;
#[path = "tools/subagents.rs"]
mod subagents;

fn input() -> RunInput {
    RunInput {
        key: InputKey {
            source: InputSource::new("tools"),
            input_id: InputId::new("test"),
        },
        content: vec![Content::Text("primary-only-task".into())],
    }
}

fn failure(code: &str) -> SafeFailure {
    SafeFailure {
        kind: ErrorKind::OutputOrLimit,
        code: code.into(),
        message: "Test candidate is invalid.".into(),
        correlation: None,
        retry_hint: Some(RetryHint::Retry),
        effect: None,
    }
}

fn finish(reason: FinishReason) -> Step {
    Step::Emit(ProviderEvent::Finished {
        reason,
        safe_detail: None,
    })
}

fn call(id: u32, name: &str, output: bool) -> Step {
    let kind = if output {
        PartKind::OutputCall {
            name: name.into(),
            provider_call_id: None,
        }
    } else {
        PartKind::FunctionCall {
            name: name.into(),
            provider_call_id: None,
        }
    };
    Step::Emit(ProviderEvent::PartStart { id, kind })
}

fn close(id: u32, value: &Value) -> Step {
    Step::Emit(ProviderEvent::PartEnd {
        id,
        value: Some(PartValue::Arguments(value.to_string())),
    })
}

fn argument_turn(name: &str, args: &Value) -> Vec<Step> {
    vec![
        call(0, name, false),
        close(0, args),
        finish(FinishReason::ToolRequest),
    ]
}

fn text(value: &str) -> Vec<Step> {
    vec![
        Step::Emit(ProviderEvent::PartStart {
            id: 88,
            kind: PartKind::Text,
        }),
        Step::Emit(ProviderEvent::PartEnd {
            id: 88,
            value: Some(PartValue::Text(value.into())),
        }),
        finish(FinishReason::Stop),
    ]
}

fn output_turn(value: &str) -> Vec<Step> {
    vec![
        call(7, "answer", true),
        close(7, &json!({"answer": value})),
        finish(FinishReason::ToolRequest),
    ]
}

fn output_schema() -> OutputSchema {
    OutputSchema::Tools {
        declarations: vec![ToolDefinition::Function {
            name: "answer".into(),
            input_schema: json!({"type":"object", "description":"Return the business answer.", "properties":{"answer":{"type":"string"}}, "required":["answer"]}),
            description: None,
            strict: Strictness::Auto,
            defer_loading: false,
        }],
        forced_choice: None,
    }
}

fn output_contract() -> OutputContract<String> {
    OutputContract::new(
        output_schema(),
        |candidate| match candidate {
            OutputCandidate::Tool { arguments, .. } => arguments["answer"]
                .as_str()
                .map(str::to_owned)
                .ok_or_else(|| failure("invalid_candidate")),
            _ => unreachable!(),
        },
        |value| {
            if value == "invalid" {
                Err(failure("invalid_candidate"))
            } else {
                Ok(())
            }
        },
        |_| None,
    )
}

#[cfg(feature = "otel")]
fn trace_fixture() -> (
    opentelemetry_sdk::trace::SdkTracerProvider,
    opentelemetry_sdk::trace::InMemorySpanExporter,
    impl Fn() -> owlagent_harness::otel::OtelConfig,
) {
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
    use owlagent_harness::otel::{OtelConfig, TraceLevel};
    let spans = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(spans.clone())
        .build();
    let host = provider.clone();
    (provider, spans, move || {
        let mut config = OtelConfig::default().with_tracer_provider(host.clone());
        config.trace_level = Some(TraceLevel::Verbose);
        config
    })
}

fn builder() -> AgentBuilder<(), String> {
    AgentBuilder::new("tool-conformance")
        .default_dependencies(|| ())
        .unpriced()
}

fn counting_tool(d: ToolDeclaration, calls: &Arc<AtomicUsize>, decode: bool) -> Tool<()> {
    let calls = calls.clone();
    Tool::raw_standalone(
        d,
        move |value| {
            if decode {
                Ok(value)
            } else {
                Err(failure("invalid_arguments"))
            }
        },
        None,
        move |_: Value, _| {
            calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        },
        |()| Ok(vec![Content::Text("target-result".into())]),
    )
}

fn model(turns: impl IntoIterator<Item = Vec<Step>>) -> Arc<ScriptedModel> {
    Arc::new(ScriptedModel::from_steps(turns))
}

async fn run(agent: &Agent<(), String>, host: &TestHost) -> RunResult<String> {
    Box::pin(agent.run(input()).host(host.bindings().0))
        .await
        .unwrap()
}

fn reply_group(result: &RunResult<String>, index: usize) -> Vec<RequestPart> {
    let mut index = index;
    let terminal = result.checkpoint.latest_candidate().unwrap();
    let history = &terminal.state().history;
    for messages in history.messages.windows(2) {
        if let [Message::Response(response), Message::Request(request)] = messages {
            let batch = CallBatch::from_response(history.scope.clone(), response).unwrap();
            if batch.slots().is_empty() {
                continue;
            }
            validate_batch_for_request(&history.scope, &batch, request).unwrap();
            if index == 0 {
                return request.parts.clone();
            }
            index -= 1;
        }
    }
    panic!("missing reply group")
}

fn disposition(part: &RequestPart) -> &CallDisposition {
    let RequestPart::ToolReturn(part) = part else {
        panic!("expected return: {part:?}")
    };
    &part.disposition
}

#[tokio::test]
async fn mixed_settlement_selects_the_first_emitted_output_and_never_serializes_the_value() {
    let calls = Arc::new(AtomicUsize::new(0));
    let agent = builder()
        .output(output_contract())
        .tool(counting_tool(
            ToolDeclaration::new("work", json!({"type":"object"})),
            &calls,
            true,
        ))
        .build()
        .unwrap();
    let model = model([vec![
        call(10, "answer", true),
        call(1, "work", false),
        call(2, "answer", true),
        close(2, &json!({"answer":"second"})),
        close(1, &json!({})),
        close(10, &json!({"answer":"first"})),
        finish(FinishReason::ToolRequest),
    ]]);
    let host = TestHost::new(model).with_execution(Arc::new(TestExecution::default()), false);
    let result = run(&agent, &host).await;
    assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
    assert_eq!(result.output.as_deref(), Some("first"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let replies = reply_group(&result, 0);
    assert_eq!(
        disposition(&replies[0]),
        &CallDisposition::Output(OutputSettlement::Selected)
    );
    assert_eq!(disposition(&replies[1]), &CallDisposition::Returned);
    assert_eq!(
        disposition(&replies[2]),
        &CallDisposition::Output(OutputSettlement::Unused)
    );
    assert!(matches!(&replies[0], RequestPart::ToolReturn(part) if part.content.is_empty()));
}

#[tokio::test]
async fn invalid_first_output_retries_without_falling_through_and_function_text_continues_primary()
{
    let calls = Arc::new(AtomicUsize::new(0));
    let agent = builder()
        .output(output_contract())
        .max_output_retries(1)
        .tool(counting_tool(
            ToolDeclaration::new("work", json!({"type":"object"})),
            &calls,
            true,
        ))
        .build()
        .unwrap();
    let mut function = text("ignored text");
    function.pop();
    function.extend(argument_turn("work", &json!({})));
    let model = model([
        vec![
            call(0, "answer", true),
            call(1, "answer", true),
            close(1, &json!({"answer":"not selected"})),
            close(0, &json!({"answer":"invalid"})),
            finish(FinishReason::Stop),
        ],
        function,
        output_turn("final"),
    ]);
    let host = TestHost::new(model).with_execution(Arc::new(TestExecution::default()), false);
    let result = run(&agent, &host).await;
    assert_eq!(result.output.as_deref(), Some("final"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    sdk::assert_valid_cut_and_public_history(&result);
    let replies = reply_group(&result, 0);
    assert!(
        matches!(&replies[0], RequestPart::RetryPrompt { call: Some(call), .. } if call.ordinal == 0)
    );
    assert_eq!(
        disposition(&replies[1]),
        &CallDisposition::Output(OutputSettlement::Unused)
    );
    let reasons: Vec<_> = host
        .evidence()
        .admissions
        .into_iter()
        .map(|record| record.reason)
        .collect();
    assert_eq!(
        reasons,
        [
            NewGenerationReason::Primary,
            NewGenerationReason::OutputRetry,
            NewGenerationReason::Primary
        ]
    );
}

#[tokio::test]
async fn correction_suppresses_output_and_exhaustion_skips_new_siblings() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut bad = ToolDeclaration::new("bad", json!({"type":"object"}));
    bad.retry_limit = 1;
    let agent = builder()
        .output(output_contract())
        .tool(counting_tool(bad, &calls, false))
        .tool(counting_tool(
            ToolDeclaration::new("work", json!({"type":"object"})),
            &calls,
            true,
        ))
        .build()
        .unwrap();
    let batch = || {
        vec![
            call(0, "answer", true),
            call(1, "bad", false),
            call(2, "work", false),
            close(0, &json!({"answer":"would pass"})),
            close(1, &json!({})),
            close(2, &json!({})),
            finish(FinishReason::ToolRequest),
        ]
    };
    let host = TestHost::new(model([batch(), batch()]))
        .with_execution(Arc::new(TestExecution::default()), false);
    let result = run(&agent, &host).await;
    assert!(
        matches!(result.outcome.disposition(), RunDisposition::Failed(error) if error.code == "tool_retry_limit")
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    for index in 0..2 {
        assert_eq!(
            disposition(&reply_group(&result, index)[0]),
            &CallDisposition::Output(OutputSettlement::Suppressed)
        );
    }
    assert!(matches!(
        disposition(&reply_group(&result, 1)[2]),
        CallDisposition::Skipped { .. }
    ));
}

#[tokio::test]
async fn informational_denial_coexists_with_output_but_required_denial_suppresses_it() {
    for required in [false, true] {
        let calls = Arc::new(AtomicUsize::new(0));
        let mut tool = ToolDeclaration::new("blocked", json!({"type":"object"}));
        tool.permission = PermissionMode::Deny;
        tool.required = required;
        let agent = builder()
            .output(output_contract())
            .tool(counting_tool(tool, &calls, true))
            .build()
            .unwrap();
        let host = TestHost::new(model([vec![
            call(0, "answer", true),
            call(1, "blocked", false),
            close(0, &json!({"answer":"good"})),
            close(1, &json!({})),
            finish(FinishReason::ToolRequest),
        ]]))
        .with_execution(Arc::new(TestExecution::default()), false);
        let result = run(&agent, &host).await;
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(result.output.as_deref(), (!required).then_some("good"));
        let replies = reply_group(&result, 0);
        assert!(matches!(
            disposition(&replies[1]),
            CallDisposition::Denied { .. }
        ));
        assert_eq!(
            disposition(&replies[0]),
            &CallDisposition::Output(if required {
                OutputSettlement::Suppressed
            } else {
                OutputSettlement::Selected
            })
        );
    }
}

fn group(tool: &mut ToolDeclaration) {
    tool.presentation.group = Some(ToolGroup {
        name: "files_".into(),
        description: "Ungreppable group marker".into(),
    });
}

#[tokio::test]
async fn proxy_uses_a_closed_directory_and_shares_target_corrections_without_envelope_leak() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut tool = ToolDeclaration::new("hidden_marker", json!({"type":"object"}));
    group(&mut tool);
    let agent = builder()
        .tool(counting_tool(tool, &calls, true))
        .build()
        .unwrap();
    let name = "hidden_marker";
    let model = model([
        argument_turn("discover_tools", &json!({"query":"marker"})),
        argument_turn(
            "call_tool",
            &json!({"group":"files_","name":"miss","arguments":{}}),
        ),
        argument_turn(
            "call_tool",
            &json!({"group":"files_","name":name,"arguments":{}}),
        ),
        text("done"),
    ]);
    let host =
        TestHost::new(model.clone()).with_execution(Arc::new(TestExecution::default()), false);
    let result = run(&agent, &host).await;
    assert_eq!(result.output.as_deref(), Some("done"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    for (request, _) in model.received() {
        assert_eq!(request.tools().len(), 5);
        let tools = serde_json::to_string(request.tools()).unwrap();
        assert!(!tools.contains(name));
        assert!(!tools.contains("Ungreppable"));
        assert!(
            request
                .tools()
                .iter()
                .all(|tool| matches!(tool, ToolDefinition::Function { .. }))
        );
    }
    assert!(
        matches!(&reply_group(&result, 0)[0], RequestPart::ToolReturn(part) if format!("{:?}", part.content).contains("files_u__hidden_marker"))
    );
    assert!(
        matches!(&reply_group(&result, 1)[0], RequestPart::ToolReturn(part) if format!("{:?}", part.content).contains("Rediscover"))
    );
}

#[tokio::test]
async fn output_only_text_is_one_general_retry_and_cannot_extend_the_output_budget() {
    let agent = builder()
        .output(output_contract())
        .max_output_retries(1)
        .build()
        .unwrap();
    let model = model([text("wrong mode"), output_turn("invalid")]);
    let host = TestHost::new(model.clone());
    let result = run(&agent, &host).await;
    let requests = model.received();
    assert_eq!(requests.len(), 2);
    let retry = requests[1].0.history().messages.last().unwrap();
    assert!(
        matches!(retry, Message::Request(request) if request.parts.iter().filter(|part| matches!(part, RequestPart::RetryPrompt { call: None, .. })).count() == 1)
    );
    assert!(matches!(
        disposition(&reply_group(&result, 0)[0]),
        CallDisposition::Output(OutputSettlement::Failed(_))
    ));
    assert!(matches!(
        result.outcome.disposition(),
        RunDisposition::Failed(_)
    ));
}

#[tokio::test]
async fn capability_activates_strict_deferred_loading_on_a_supporting_route() {
    use owlagent_harness::{
        capability::{Capability, CapabilityId},
        run::ModelSettingsPatch,
    };
    use owlagent_model::{Deferral, Support, testing::fixture_profile};

    struct LazyTools(CapabilityId);
    impl Capability for LazyTools {
        fn id(&self) -> &CapabilityId {
            &self.0
        }
        fn model_settings(&self) -> ModelSettingsPatch {
            ModelSettingsPatch {
                deferral: Some(Deferral::Standalone),
                ..Default::default()
            }
        }
    }
    let mut profile = fixture_profile();
    profile.capabilities.strict_tools = Support::Yes;
    profile.capabilities.defer_standalone = Support::Yes;
    let model = Arc::new(ScriptedModel::from_steps([text("done")]).with_profile(profile));
    let host =
        TestHost::new(model.clone()).with_execution(Arc::new(TestExecution::default()), false);
    let mut declaration = ToolDeclaration::new("lookup", json!({"type":"object"}));
    declaration.strict = Strictness::Required;
    declaration.defer_loading = true;
    let agent = builder()
        .capability(LazyTools(CapabilityId::new("lazy")))
        .tool(counting_tool(declaration, &Arc::default(), true))
        .build()
        .unwrap();
    assert_eq!(run(&agent, &host).await.into_output().unwrap(), "done");
    let received = model.received();
    assert_eq!(
        received[0].0.settings().deferral,
        Some(Deferral::Standalone)
    );
    assert!(matches!(
        received[0].0.tools(),
        [ToolDefinition::Function {
            strict: Strictness::Required,
            defer_loading: true,
            ..
        }]
    ));
}

struct RotatingTools {
    id: owlagent_harness::capability::CapabilityId,
    calls: Arc<AtomicUsize>,
    steps: std::sync::Mutex<Vec<u32>>,
}

impl owlagent_harness::capability::Capability for RotatingTools {
    fn id(&self) -> &owlagent_harness::capability::CapabilityId {
        &self.id
    }

    fn bind(
        self: std::sync::Arc<Self>,
        _: owlagent_harness::run::BindContext<'_>,
    ) -> Result<owlagent_harness::capability::Binding, owlagent_core::SafeFailure> {
        Ok(owlagent_harness::capability::Binding::default().with_hooks(self))
    }
}
impl owlagent_harness::capability::BoundCapability for RotatingTools {
    fn toolsets(
        self: std::sync::Arc<Self>,
    ) -> Vec<std::sync::Arc<dyn owlagent_harness::tools::BoundToolset>> {
        vec![self]
    }
}
impl owlagent_harness::tools::BoundToolset for RotatingTools {
    fn id(&self) -> &'static str {
        "RotatingTools"
    }
    fn prepare<'a>(
        &'a self,
        context: owlagent_harness::capability::RunView<'a>,
    ) -> owlagent_harness::capability::HookFuture<'a, owlagent_harness::tools::Toolset> {
        assert_eq!(context.owner(), &self.id);
        assert!(context.deps::<()>().is_none());
        self.steps.lock().unwrap().push(context.summary().step);
        let tool = counting_tool(
            ToolDeclaration::new(
                format!("turn_{}", context.summary().step),
                json!({"type":"object"}),
            ),
            &self.calls,
            true,
        );
        Box::pin(async { Ok(owlagent_harness::tools::Toolset::default().tool(tool)) })
    }
}

#[tokio::test]
async fn owner_contribution_is_frozen_once_per_step_and_old_names_are_closed() {
    let capability = Arc::new(RotatingTools {
        id: owlagent_harness::capability::CapabilityId::new("rotating-tools"),
        calls: Arc::new(AtomicUsize::new(0)),
        steps: std::sync::Mutex::new(Vec::new()),
    });
    let agent = builder()
        .capability_arc(capability.clone())
        .build()
        .unwrap();
    let model = model([
        argument_turn("turn_0", &json!({})),
        argument_turn("turn_0", &json!({})),
    ]);
    let host =
        TestHost::new(model.clone()).with_execution(Arc::new(TestExecution::default()), false);
    let result = run(&agent, &host).await;
    assert!(matches!(
        result.outcome.disposition(),
        RunDisposition::Failed(_)
    ));
    assert_eq!(*capability.steps.lock().unwrap(), [0, 1]);
    assert_eq!(capability.calls.load(Ordering::SeqCst), 1);
    let requests = model.received();
    assert_eq!(requests[0].0.tools()[0].name(), "turn_0");
    assert_eq!(requests[1].0.tools()[0].name(), "turn_1");
}

#[tokio::test]
async fn dropping_next_after_handoff_does_not_cancel_the_driver_or_lose_unwind() {
    use owlagent_harness::{
        capability::{
            Binding, BoundCapability, Call, Capability, CapabilityId, HookFuture, RunDraft,
        },
        run::{AgentContext, BindContext},
    };
    struct Observer {
        id: CapabilityId,
        dispatch: bool,
        exited: Arc<AtomicUsize>,
    }
    impl Capability for Observer {
        fn id(&self) -> &CapabilityId {
            &self.id
        }
        fn bind(self: Arc<Self>, _: BindContext<'_>) -> Result<Binding, SafeFailure> {
            Ok(Binding::default().with_hooks(self))
        }
    }
    impl BoundCapability for Observer {
        fn wrap_run<'a>(&'a self, call: Call<'a, RunDraft>) -> HookFuture<'a> {
            Box::pin(async move {
                let mut next = call.proceed();
                if self.dispatch {
                    assert!(futures_util::poll!(&mut next).is_pending());
                }
                drop(next);
                Err(failure("observer_stopped"))
            })
        }
        fn on_run_exit<'a>(
            &'a self,
            _: AgentContext<'a>,
            _: &'a RunDisposition,
        ) -> HookFuture<'a, ()> {
            self.exited.fetch_add(1, Ordering::SeqCst);
            Box::pin(std::future::ready(Ok(())))
        }
    }
    for dispatch in [false, true] {
        let exited = Arc::new(AtomicUsize::new(0));
        let calls = Arc::new(AtomicUsize::new(0));
        let agent = builder()
            .capability(Observer {
                id: CapabilityId::new("observer"),
                dispatch,
                exited: exited.clone(),
            })
            .tool(counting_tool(
                ToolDeclaration::new("invoke", json!({"type":"object"})),
                &calls,
                true,
            ))
            .build()
            .unwrap();
        let provider = model([argument_turn("invoke", &json!({})), text("done")]);
        let host = TestHost::new(provider.clone())
            .with_execution(Arc::new(TestExecution::default()), false);
        let result = run(&agent, &host).await;
        assert_eq!(exited.load(Ordering::SeqCst), 1);
        if dispatch {
            assert_eq!(result.output.as_deref(), Some("done"));
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            assert_eq!(reply_group(&result, 0).len(), 1);
        } else {
            assert!(
                matches!(result.outcome.disposition(), RunDisposition::Failed(error) if error.code == "observer_stopped")
            );
            assert!(provider.received().is_empty());
        }
    }
}
