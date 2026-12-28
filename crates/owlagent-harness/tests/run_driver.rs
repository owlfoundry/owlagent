#[path = "common/http.rs"]
mod http;

use std::{
    collections::BTreeSet,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use futures_util::{StreamExt, stream};
use owlagent_core::BoxFuture;
use owlagent_core::{
    Content, EffectDisposition, ErrorKind, InputId, InputKey, InputSource, Message, RequestPart,
    RequestUsage, ResponseStatus, RetryHint, SafeFailure, Usage, UsageUpdate, UsageUpdateMode,
};
use owlagent_harness::{
    Agent, AgentBuilder, RunEvent, RunInput, RunResult, RunStream,
    capability::{
        Binding, Capability, CapabilityId, CapabilityRequirements, PostRunContext,
        PostRunParticipant,
    },
    checkpoint::{BoundaryKind, Frontier},
    composition::{JsonProjection, OutputCandidate, OutputContract, OutputSchema},
    run::{
        AgentContext, BindContext, BudgetLimits, HostConfiguration, RunDisposition, RunLimits,
        RunObservation, RunOverrides,
    },
    testing::{CutFault, TestHost, TestReporting},
};
use owlagent_model::{
    DispatchDisposition, DispatchError, FinishReason, NewGenerationReason, PartKind, PartValue,
    ProviderEvent, SuspensionRequirements, Transport,
    testing::{FunctionModel, ScriptedModel, Step, StepBarrier, TestModel, Turn},
};
use serde_json::{Value, json};

fn input() -> RunInput {
    RunInput {
        key: InputKey {
            source: InputSource::new("test"),
            input_id: InputId::new("hello"),
        },
        content: vec![
            Content::Text("é🦉e\u{301}".into()),
            Content::Text("repeat".into()),
            Content::Text("repeat".into()),
        ],
    }
}

fn text_agent() -> Agent<(), String> {
    AgentBuilder::new("test")
        .instructions("文")
        .default_dependencies(|| ())
        .output(OutputContract::text())
        .unpriced()
        .build()
        .unwrap()
}

fn error(code: &str, kind: ErrorKind) -> SafeFailure {
    SafeFailure {
        code: code.into(),
        kind,
        message: "Test failure.".into(),
        retry_hint: None,
        effect: None,
        correlation: None,
    }
}

fn failed<O>(result: &RunResult<O>) -> &SafeFailure {
    let RunDisposition::Failed(failure) = result.outcome.disposition() else {
        panic!("expected failure, got {:?}", result.outcome.disposition());
    };
    failure
}

async fn drain<O>(mut stream: RunStream<O>) -> (Vec<RunObservation>, RunResult<O>) {
    let mut events = Vec::new();
    let mut sequence = 0;
    while let Some(event) = stream.next().await {
        sequence += 1;
        match event {
            RunEvent::Observation {
                header,
                observation,
            } => {
                assert_eq!(header.sequence, sequence);
                events.push(observation);
            }
            RunEvent::Result(event) => {
                assert_eq!(event.header.sequence, sequence);
                assert_eq!(
                    &event.header.run_id,
                    &event.result.outcome.identity().run_id
                );
                assert!(stream.next().await.is_none());
                return (events, event.result);
            }
        }
    }
    panic!("missing Harness terminal");
}

fn finish(reason: FinishReason) -> Step {
    Step::Emit(ProviderEvent::Finished {
        reason,
        safe_detail: None,
    })
}
fn usage(position: u64, input: Option<u64>, output: Option<u64>) -> UsageUpdate {
    UsageUpdate {
        position,
        mode: UsageUpdateMode::Cumulative,
        usage: RequestUsage {
            counts: Usage {
                input_tokens: input,
                output_tokens: output,
                ..Usage::default()
            },
            issues: Vec::new(),
        },
    }
}
fn text(value: &str) -> [Step; 2] {
    [
        Step::Emit(ProviderEvent::PartStart {
            id: 1,
            kind: PartKind::Text,
        }),
        Step::Emit(ProviderEvent::PartEnd {
            id: 1,
            value: Some(PartValue::Text(value.into())),
        }),
    ]
}

#[tokio::test]
async fn driver_projects_definition_instructions_for_a_developer_only_route() {
    let mut profile = owlagent_model::testing::fixture_profile();
    profile.route.origin.adapter = "openai".into();
    profile.capabilities.instruction_roles = Some(BTreeSet::from(["developer".into()]));
    let model = Arc::new(
        ScriptedModel::from_steps([Vec::from(text("answer"))
            .into_iter()
            .chain([finish(FinishReason::Stop)])
            .collect()])
        .with_profile(profile),
    );
    let (_, result) = drain(
        text_agent()
            .run(input())
            .host(TestHost::new(model.clone()).bindings().0)
            .stream(),
    )
    .await;
    assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
    let received = model.received();
    assert_eq!(received.len(), 1);
    let instruction = &received[0].0.instructions()[0];
    assert_eq!(instruction.role.as_deref(), Some("developer"));
    assert_eq!(instruction.content, [Content::Text("文".into())]);
    assert_eq!(
        instruction.stability,
        owlagent_model::InstructionStability::Static
    );
}

#[tokio::test]
async fn native_media_urls_are_checked_without_an_optional_media_projection() {
    for url in [
        "gs://test-bucket/private.pdf",
        "https://GenerativeLanguage.GoogleAPIs.com.:443/v1beta/files/secret",
        "https://bucket.storage.googleapis.com/private.pdf",
    ] {
        let model = Arc::new(ScriptedModel::from_steps([]));
        let host = TestHost::new(model.clone());
        let mut request = input();
        request.content = vec![Content::Document {
            media_type: "application/pdf".into(),
            source: owlagent_core::MediaSource::Url(url.into()),
            display_name: None,
        }];
        let bindings = host
            .bindings()
            .0
            .with_provider_file_authorizer(Arc::new(|_, _, _| {
                panic!("ordinary URL must not enter provider-file authorization");
            }));
        let (_, result) = drain(text_agent().run(request).host(bindings).stream()).await;
        assert_eq!(failed(&result).code, "invalid_media_url", "{url}");
        assert_eq!(host.evidence().admissions.len(), 0);
        assert_eq!(model.received().len(), 0);
    }
}

#[tokio::test]
async fn lazy_start_and_no_started_for_failed_preflight() {
    let host = TestHost::new(Arc::new(TestModel::new()));
    let agent = text_agent();
    let (bindings, cancellation) = host.bindings();
    let stream = agent.run(input()).host(bindings).stream();
    let recovery = stream.usage_recovery();
    drop(stream);
    tokio::task::yield_now().await;
    assert_eq!(host.evidence().admissions.len(), 0);
    assert_eq!(recovery.read().0.records.len(), 0);
    assert!(!cancellation.is_cancelled());

    let (bindings, token) = host.bindings();
    token.cancel();
    let (events, result) = drain(agent.run(input()).host(bindings).stream()).await;
    assert_eq!(events.len(), 0);
    assert_eq!(result.outcome.disposition(), &RunDisposition::Cancelled);

    let (bindings, _) = host.bindings();
    let mut invalid = input();
    invalid.content.clear();
    let (events, result) = drain(agent.run(invalid).host(bindings).stream()).await;
    assert_eq!(events.len(), 0);
    assert_eq!(failed(&result).code, "invalid_run_input");

    let (bindings, _) = host.clone().with_reporting(TestReporting::None).bindings();
    let bindings = bindings.replace_host_configuration(HostConfiguration {
        require_usage_reporting: true,
        ..Default::default()
    });
    let (events, result) = drain(agent.run(input()).host(bindings).stream()).await;
    assert_eq!(events.len(), 0);
    assert_eq!(failed(&result).code, "usage_reporter_missing");
    assert_eq!(host.evidence().admissions.len(), 0);
}

#[tokio::test]
async fn zero_budget_and_denied_host_admission_have_started_but_no_accounting() {
    let host = TestHost::new(Arc::new(TestModel::new()));
    let agent = text_agent();
    let (bindings, _) = host.bindings();
    let overrides = RunOverrides {
        limits: RunLimits {
            budget: BudgetLimits {
                requests: Some(0),
                ..Default::default()
            },
            ..Default::default()
        },
        ..Default::default()
    };
    let (events, result) = drain(
        agent
            .run(input())
            .overrides(overrides)
            .host(bindings)
            .stream(),
    )
    .await;
    assert_eq!(
        events,
        [
            RunObservation::RunStarted,
            RunObservation::StepStarted { ordinal: 0 },
            RunObservation::StepFinished { ordinal: 0 }
        ]
    );
    assert_eq!(failed(&result).code, "usage_limit_exceeded");
    assert_eq!(result.usage, owlagent_harness::run::BudgetUsage::default());
    assert_eq!(host.evidence().admissions.len(), 0);

    let (bindings, _) = host.bindings();
    host.reject_admission(true);
    let (events, result) = drain(agent.run(input()).host(bindings).stream()).await;
    assert_eq!(
        events,
        [
            RunObservation::RunStarted,
            RunObservation::StepStarted { ordinal: 0 },
            RunObservation::StepFinished { ordinal: 0 }
        ]
    );
    assert_eq!(failed(&result).code, "model_call_check_failed");
    assert_eq!(host.evidence().admissions.len(), 1);
    assert_eq!(host.evidence().offers.len(), 0);
    assert_eq!(result.usage_snapshot.records.len(), 0);
}

#[tokio::test]
async fn deferred_requires_a_checkpoint_sink_even_with_host_support() {
    let host = TestHost::new(Arc::new(TestModel::new()));
    let (bindings, _) = host.bindings();
    let bindings = bindings.replace_host_configuration(HostConfiguration {
        deferred_tools_supported: true,
        ..Default::default()
    });
    let (events, result) = drain(
        text_agent()
            .run(input())
            .overrides(RunOverrides {
                deferred_tools: Some(true),
                ..Default::default()
            })
            .host(bindings)
            .stream(),
    )
    .await;
    assert_eq!(events.len(), 0);
    assert_eq!(failed(&result).code, "checkpoint_sink_required");
    assert_eq!(host.evidence().admissions.len(), 0);
}

struct Lifecycle {
    id: CapabilityId,
    log: Arc<Mutex<Vec<(&'static str, String)>>>,
    fail: Option<&'static str>,
    required: bool,
    post: Arc<AtomicUsize>,
}
impl Lifecycle {
    fn note(&self, phase: &'static str) -> Result<(), SafeFailure> {
        self.log
            .lock()
            .unwrap()
            .push((phase, self.id.as_str().to_owned()));
        if self.fail == Some(phase) {
            Err(error(phase, ErrorKind::CapabilityOrLifecycle))
        } else {
            Ok(())
        }
    }
}

struct Post(Arc<AtomicUsize>);
impl PostRunParticipant for Post {
    fn invoke<'a>(&'a mut self, _: PostRunContext<'a>) -> BoxFuture<'a, Result<(), SafeFailure>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(std::future::ready(Ok(())))
    }
}

macro_rules! hook {
    ($name:ident, $facts:ty, $phase:literal) => {
        fn $name<'a>(
            &'a self,
            _: AgentContext<'a>,
            _: &'a $facts,
        ) -> BoxFuture<'a, Result<(), SafeFailure>> {
            Box::pin(std::future::ready(self.note($phase)))
        }
    };
}
impl Capability for Lifecycle {
    fn id(&self) -> &CapabilityId {
        &self.id
    }
    fn requirements(&self) -> CapabilityRequirements {
        let mut requirements = CapabilityRequirements::default();
        requirements.cleanup_required = self.required;
        requirements
    }
    fn bind(self: std::sync::Arc<Self>, _: BindContext<'_>) -> Result<Binding, SafeFailure> {
        self.note("bind")?;
        Ok(Binding::default()
            .with_post_run(Post(self.post.clone()))
            .with_hooks(self))
    }
}
impl owlagent_harness::capability::BoundCapability for Lifecycle {
    fn on_run_enter<'a>(&'a self, _: AgentContext<'a>) -> BoxFuture<'a, Result<(), SafeFailure>> {
        Box::pin(std::future::ready(self.note("run_enter")))
    }
    hook!(on_run_exit, RunDisposition, "run_exit");
    fn wrap_step<'a>(
        &'a self,
        c: owlagent_harness::capability::Call<'a, owlagent_harness::capability::StepDraft>,
    ) -> owlagent_harness::capability::HookFuture<'a> {
        Box::pin(async move {
            self.note("step_enter")?;
            let result = c.proceed().await;
            self.note("step_exit")?;
            result
        })
    }
    fn observe<'a>(
        &'a self,
        _: owlagent_harness::capability::RunView<'a>,
        fact: &'a owlagent_harness::capability::RunFact,
    ) -> BoxFuture<'a, Result<(), SafeFailure>> {
        use owlagent_harness::capability::RunFact;
        if matches!(fact, RunFact::AttemptFinished(_)) && self.fail == Some("panic_exit") {
            return Box::pin(async { panic!("inner cleanup failed") });
        }
        let result = match fact {
            RunFact::AttemptStarted(_) => self.note("attempt_enter"),
            RunFact::AttemptFinished(_) => self.note("attempt_exit"),
            RunFact::ModelRequest(_) => self.note("request"),
            RunFact::ModelResponse(_) => self.note("response"),
            _ => Ok(()),
        };
        Box::pin(std::future::ready(result))
    }
}

fn owners(
    fail: Option<&'static str>,
    required: bool,
) -> (AgentBuilder<(), String>, Arc<Lifecycle>) {
    let a = Arc::new(Lifecycle {
        id: CapabilityId::new("a"),
        log: Arc::default(),
        fail: None,
        required: true,
        post: Arc::default(),
    });
    let b = Arc::new(Lifecycle {
        id: CapabilityId::new("b"),
        log: a.log.clone(),
        fail,
        required,
        post: a.post.clone(),
    });
    (
        AgentBuilder::new("test")
            .output(OutputContract::text())
            .unpriced()
            .capability_arc(a.clone())
            .capability_arc(b),
        a,
    )
}

#[tokio::test]
async fn panicking_attempt_observer_preserves_outer_cleanup_and_optional_success() {
    let (builder, outer) = owners(Some("panic_exit"), false);
    let agent = builder.build().unwrap();
    let host = TestHost::new(Arc::new(TestModel::new()));
    let result = agent.run(input()).host(host.bindings().0).await.unwrap();
    assert!(result.output.is_some());
    let [issue] = result.outcome.cleanup_issues() else {
        panic!("one cleanup issue")
    };
    assert_eq!(issue.owner.as_str(), "b");
    assert_eq!(issue.failure.code, "capability_interrupted");
    assert!(
        outer
            .log
            .lock()
            .unwrap()
            .contains(&("attempt_exit", "a".into()))
    );
}

#[tokio::test]
async fn inner_lifecycles_are_ordered_and_required_exit_failure_revokes_output() {
    for required in [false, true] {
        let (builder, a) = owners(Some("attempt_exit"), required);
        let agent = builder.build().unwrap();
        let host = TestHost::new(Arc::new(TestModel::new()));
        let result = agent.run(input()).host(host.bindings().0).await.unwrap();
        assert_eq!(
            a.log
                .lock()
                .unwrap()
                .iter()
                .map(|(step, owner)| (*step, owner.as_str()))
                .collect::<Vec<_>>(),
            [
                ("bind", "a"),
                ("bind", "b"),
                ("run_enter", "a"),
                ("run_enter", "b"),
                ("step_enter", "a"),
                ("step_enter", "b"),
                ("attempt_enter", "a"),
                ("attempt_enter", "b"),
                ("request", "a"),
                ("request", "b"),
                ("response", "a"),
                ("response", "b"),
                ("attempt_exit", "b"),
                ("attempt_exit", "a"),
                ("step_exit", "b"),
                ("step_exit", "a"),
                ("run_exit", "b"),
                ("run_exit", "a"),
            ]
        );
        assert!(
            matches!(result.public_history.messages.last(), Some(Message::Response(response)) if response.status == ResponseStatus::Accepted)
        );
        assert_eq!(result.outcome.cleanup_issues().len(), 1);
        assert_eq!(result.output.is_none(), required);
        if required {
            assert_eq!(failed(&result).code, "attempt_exit");
        }
        assert!(result.post_run.is_some());
        assert_eq!(a.post.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn failed_entry_only_unwinds_successfully_entered_owners() {
    for phase in ["bind", "run_enter", "step_enter", "attempt_enter"] {
        let (builder, a) = owners(Some(phase), true);
        let host = TestHost::new(Arc::new(TestModel::new()));
        let (events, result) = drain(
            builder
                .build()
                .unwrap()
                .run(input())
                .host(host.bindings().0)
                .stream(),
        )
        .await;
        assert_eq!(failed(&result).code, phase);
        if matches!(phase, "step_enter" | "attempt_enter") {
            assert!(matches!(
                events.as_slice(),
                [
                    RunObservation::RunStarted,
                    RunObservation::StepStarted { ordinal: 0 },
                    RunObservation::StepFinished { ordinal: 0 }
                ]
            ));
        } else {
            assert_eq!(events, []);
        }
        assert_eq!(host.evidence().admissions.len(), 0);
        let log = a.log.lock().unwrap();
        if phase != "bind" {
            let exit = phase.replace("enter", "exit");
            assert!(
                log.iter()
                    .any(|(hook, owner)| *hook == exit && owner == "a")
            );
            assert!(
                !log.iter()
                    .any(|(hook, owner)| *hook == exit && owner == "b")
            );
        }
    }
}

async fn google_json_wire(expected: Value) -> (String, tokio::task::JoinHandle<()>) {
    use tokio::{
        io::{AsyncWriteExt, BufReader},
        net::TcpListener,
    };

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut socket = BufReader::new(socket);
        let request = http::request_body(&mut socket, None).await;
        assert_eq!(
            request["generationConfig"]["responseMimeType"],
            "application/json"
        );
        assert_eq!(request["generationConfig"]["responseSchema"], expected);
        let body = concat!(
            "data: ",
            r#"{"responseId":"fixture","candidates":[{"content":{"parts":[{"text":"{\"answer\":"}]}}]}"#,
            "\n\n",
            "data: ",
            r#"{"candidates":[{"content":{"parts":[{"text":"42}"}]},"finishReason":"STOP"}]}"#,
            "\n\n",
            "data: ",
            r#"{"usageMetadata":{"promptTokenCount":4,"candidatesTokenCount":7}}"#,
            "\n\n",
        );
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        socket
            .get_mut()
            .write_all(response.as_bytes())
            .await
            .unwrap();
    });
    (format!("http://{address}"), server)
}

#[tokio::test]
async fn native_json_contract_accepts_fragmented_google_wire_output() {
    use owlagent_model::{
        Model, Support,
        adapters::{
            CallbackAuth, EndpointPolicy, ScopedHeaders, TransportLimits,
            google::{GenerateContentOptions, GoogleDeployment, GoogleGenerateContent},
        },
    };

    let schema =
        json!({"type":"object","properties":{"answer":{"type":"integer"}},"required":["answer"]});
    let (url, server) = google_json_wire(schema.clone()).await;
    let mut profile = TestModel::default().profile().clone();
    profile.route.origin.account = Some("fixture-account".into());
    profile.capabilities.http = Support::Yes;
    profile.capabilities.native_json_schema = Support::Yes;
    let auth = Arc::new(CallbackAuth::new(|target, _| {
        Box::pin(async move {
            ScopedHeaders::for_target(
                target,
                [("x-goog-api-key", "fixture-key")],
                "fixture-account".into(),
                "1".into(),
            )
        })
    }));
    let model = GoogleGenerateContent::bind(
        profile,
        GoogleDeployment::GenerativeLanguage,
        Some(&url),
        GenerateContentOptions::default(),
        &EndpointPolicy {
            allow_loopback_cleartext: true,
            private_network_access: owlagent_core::PrivateNetworkAccess::AllowLocal,
            ..Default::default()
        },
        TransportLimits::default(),
        auth,
    )
    .unwrap();
    let host = TestHost::new(Arc::new(model)).with_local_network();
    let agent = AgentBuilder::new("wire")
        .output(OutputContract::new(
            OutputSchema::Json(schema),
            |candidate| {
                let OutputCandidate::Json(value) = candidate else {
                    panic!("expected JSON");
                };
                Ok(value)
            },
            |_| Ok(()),
            |value| Some(value.clone()),
        ))
        .unpriced()
        .build()
        .unwrap();
    let result = agent.run(input()).host(host.bindings().0).await.unwrap();
    server.await.unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
    assert_eq!(result.output, Some(json!({"answer":42})));
    assert_eq!(result.usage.tokens.output_tokens, Some(7));
}

#[tokio::test]
async fn typed_and_erased_results_keep_present_null_and_validate_once_per_run() {
    for projection in [JsonProjection::NativeSchema, JsonProjection::Prompted] {
        struct NonJson(Option<u8>);
        let validations = Arc::new(AtomicUsize::new(0));
        let count = validations.clone();
        let contract = OutputContract::new(
            OutputSchema::Json(json!({"type": "object"})),
            |value| {
                assert_eq!(value, OutputCandidate::Json(Value::Null));
                Ok(NonJson(None))
            },
            move |_| {
                count.fetch_add(1, Ordering::SeqCst);
                Ok(())
            },
            |_| Some(Value::Null),
        )
        .json_projection(projection);
        let agent = AgentBuilder::new("typed")
            .default_dependencies(|| ())
            .output(contract)
            .unpriced()
            .build()
            .unwrap();
        let host = TestHost::new(Arc::new(TestModel::new().custom_output(Value::Null)));
        let typed = agent.run(input()).host(host.bindings().0).await.unwrap();
        assert!(matches!(typed.output, Some(NonJson(None))));
        assert_eq!(typed.public_view, Some(Value::Null));
        let (_, erased) = drain(agent.definition().stream_erased(
            input(),
            host.bindings().0,
            RunOverrides::default(),
        ))
        .await;
        assert!(matches!(
            erased.output.unwrap().get::<NonJson>(),
            Some(NonJson(None))
        ));
        assert_eq!(erased.public_view, Some(Value::Null));
        assert_eq!(validations.load(Ordering::SeqCst), 2);
    }
}

#[tokio::test]
async fn retries_preserve_accepted_history_and_meter_each_generation() {
    let bad = text("null trailing")
        .into_iter()
        .chain([
            Step::Emit(ProviderEvent::Usage(usage(1, Some(1), Some(2)))),
            finish(FinishReason::Stop),
        ])
        .collect();
    let good = text("null")
        .into_iter()
        .chain([
            Step::Emit(ProviderEvent::Usage(usage(1, Some(3), Some(4)))),
            finish(FinishReason::Stop),
        ])
        .collect();
    let model = Arc::new(ScriptedModel::from_steps([bad, good]));
    let host = TestHost::new(model.clone()).with_reporting(TestReporting::Both);
    let agent = AgentBuilder::new("bounded")
        .max_output_retries(1)
        .output(
            OutputContract::new(
                OutputSchema::Json(json!(true)),
                |_| Ok(Some(None::<u8>)),
                |_| Ok(()),
                |_| Some(Value::Null),
            )
            .json_projection(JsonProjection::Prompted),
        )
        .unpriced()
        .build()
        .unwrap();
    let (events, result) = drain(agent.run(input()).host(host.bindings().0).stream()).await;
    assert_eq!(result.output, Some(Some(None)));
    assert_eq!(result.usage.requests, 2);
    assert_eq!(result.usage.tokens.input_tokens, Some(4));
    assert_eq!(result.usage.tokens.output_tokens, Some(6));
    assert_eq!(result.public_history.messages.len(), 4);
    assert!(
        matches!(&result.public_history.messages[2], Message::Request(request) if matches!(&request.parts[0], RequestPart::RetryPrompt { call: None, .. }))
    );
    assert!(events.contains(&RunObservation::Recovery {
        retry: 1,
        limit: 1,
        reason: NewGenerationReason::OutputRetry,
        delay: Duration::ZERO,
    }));
    let evidence = host.evidence();
    assert_eq!(
        evidence.admissions[1].reason,
        NewGenerationReason::OutputRetry
    );
    assert_ne!(
        evidence.admissions[0].binding,
        evidence.admissions[1].binding
    );
    assert_eq!(evidence.offers.len(), 2);
    assert_eq!(
        evidence.offers[1].after_sequence,
        evidence.offers[0].scope.sequence
    );
    assert_eq!(model.received().len(), 2);
    assert_eq!(result.pending_usage.unconfirmed, None);
    let context = result
        .usage_snapshot
        .records
        .iter()
        .find_map(|record| record.context.as_ref())
        .unwrap();
    let conversation = &context.groups[&owlagent_core::ContextGroup::Conversation];
    assert_eq!(conversation.characters, 16);
    assert_eq!(conversation.items["total"].occurrences, Some(3));
}

#[tokio::test]
async fn exhausted_and_indeterminate_budgets_and_never_hint_stop_retries() {
    for (ceiling, hint, retries, code) in [
        (None, Some(RetryHint::Never), 1, "business"),
        (None, None, 0, "business"),
        (Some(1), None, 1, "usage_limit_exceeded"),
    ] {
        let host = TestHost::new(Arc::new(TestModel::new()));
        let contract = OutputContract::new(
            OutputSchema::Text,
            |_| Ok(()),
            move |()| {
                let mut failure = error("business", ErrorKind::OutputOrLimit);
                failure.retry_hint = hint;
                Err(failure)
            },
            |()| None,
        );
        let agent = AgentBuilder::new("retries")
            .max_output_retries(retries)
            .limits(RunLimits {
                budget: BudgetLimits {
                    input_tokens: ceiling,
                    ..Default::default()
                },
                ..Default::default()
            })
            .unpriced()
            .output(contract)
            .build()
            .unwrap();
        let result = agent.run(input()).host(host.bindings().0).await.unwrap();
        assert_eq!(failed(&result).code, code);
        assert_eq!(result.usage.requests, 1);
        assert_eq!(host.evidence().admissions.len(), 1);
    }
}

#[tokio::test]
async fn unsupported_calls_do_not_accept_mixed_responses_or_create_returns() {
    for kind in [
        PartKind::FunctionCall {
            name: "tool".into(),
            provider_call_id: None,
        },
        PartKind::OutputCall {
            name: "output".into(),
            provider_call_id: None,
        },
    ] {
        let steps = text("correct answer")
            .into_iter()
            .chain([
                Step::Emit(ProviderEvent::PartStart { id: 0, kind }),
                Step::Emit(ProviderEvent::PartEnd {
                    id: 0,
                    value: Some(PartValue::Arguments("{}".into())),
                }),
                finish(FinishReason::Stop),
            ])
            .collect();
        let host = TestHost::new(Arc::new(ScriptedModel::from_steps([steps])));
        let result = text_agent()
            .run(input())
            .host(host.bindings().0)
            .await
            .unwrap();
        assert_eq!(failed(&result).code, "unsupported_tool_surface");
        assert_eq!(result.pending_usage.rejected_calls.len(), 1);
        assert_eq!(
            result.pending_usage.rejected_calls[0].1,
            EffectDisposition::NotDispatched
        );
        assert_eq!(result.public_history.messages.len(), 1);
        assert!(result.output.is_none());
    }
}

#[tokio::test]
async fn truncation_is_a_model_failure_and_possible_dispatch_counts() {
    let model = ScriptedModel::from_steps([vec![Step::Truncate]]);
    let result = text_agent()
        .run(input())
        .host(TestHost::new(Arc::new(model)).bindings().0)
        .await
        .unwrap();
    assert_eq!(failed(&result).kind, ErrorKind::ModelOrTransport);
    assert_eq!(result.usage.requests, 1);
    for (disposition, count) in [
        (DispatchDisposition::Uncertain, 1),
        (DispatchDisposition::NeverStarted, 0),
    ] {
        let model = ScriptedModel::new([Turn::Reject(DispatchError {
            cause: None,
            failure: Box::new(error("dispatch", ErrorKind::ModelOrTransport)),
            disposition,
        })]);
        let (events, result) = drain(
            text_agent()
                .run(input())
                .host(TestHost::new(Arc::new(model)).bindings().0)
                .stream(),
        )
        .await;
        assert_eq!(result.usage.requests, count);
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(
                    event,
                    RunObservation::ModelRequest {
                        transport: None,
                        ..
                    }
                ))
                .count(),
            usize::try_from(count).unwrap()
        );
    }
}

#[tokio::test]
async fn cancellation_in_the_provider_poll_keeps_the_final_usage_update() {
    let model = FunctionModel::new(|_, info| {
        stream::iter([ProviderEvent::Usage(usage(1, Some(17), Some(9)))])
            .inspect(move |_| info.cancel.cancel())
    });
    // Cancelling only the provider classifies a model failure, not a Host cancellation.
    let (events, result) = drain(
        text_agent()
            .run(input())
            .host(TestHost::new(Arc::new(model)).bindings().0)
            .stream(),
    )
    .await;
    assert_eq!(failed(&result).code, "model_cancelled");
    assert_eq!(result.usage.tokens.input_tokens, Some(17));
    assert!(events.iter().any(|event| matches!(
        event,
        RunObservation::ModelRequest {
            transport: Some(Transport::InMemory),
            ..
        }
    )));
}

// After consuming RunStarted, ModelRequest occupies one of the 16 queue slots.
// The 16th text delta is pulled but cannot be enqueued without another consumer poll.
// The unread queue starts with STEP, request and text-part start frames.
const BLOCKED_DELTAS: usize = 14;

fn backpressured_model(
    complete_replacement: bool,
) -> (FunctionModel, Arc<tokio::sync::Notify>, Arc<AtomicUsize>) {
    let blocked = Arc::new(tokio::sync::Notify::new());
    let pulls = Arc::new(AtomicUsize::new(0));
    let notify = blocked.clone();
    let count = pulls.clone();
    let model = FunctionModel::new(move |_, _| {
        if complete_replacement && count.load(Ordering::SeqCst) != 0 {
            return stream::iter(
                text("replacement")
                    .into_iter()
                    .chain([finish(FinishReason::Stop)])
                    .map(|step| {
                        let Step::Emit(event) = step else {
                            unreachable!()
                        };
                        event
                    }),
            )
            .boxed();
        }
        let notify = notify.clone();
        let count = count.clone();
        stream::iter(
            std::iter::once(ProviderEvent::PartStart {
                id: 1,
                kind: PartKind::Text,
            })
            .chain((0..256).map(move |_| {
                if count.fetch_add(1, Ordering::SeqCst) + 1 == BLOCKED_DELTAS {
                    notify.notify_one();
                }
                ProviderEvent::PartDelta {
                    id: 1,
                    delta: owlagent_model::PartDelta::Text("a".into()),
                }
            })),
        )
        .boxed()
    });
    (model, blocked, pulls)
}

#[tokio::test]
async fn dropping_a_blocked_stream_detaches_usage_and_cleans_up_without_its_consumer() {
    let (model, blocked, pulls) = backpressured_model(false);
    let host = TestHost::new(Arc::new(model));
    let (bindings, parent) = host.bindings();
    let (builder, observer) = owners(None, true);
    let mut stream = builder
        .build()
        .unwrap()
        .run(input())
        .host(bindings)
        .stream();
    let recovery = stream.usage_recovery();
    assert!(matches!(
        stream.next().await,
        Some(RunEvent::Observation {
            observation: RunObservation::RunStarted,
            ..
        })
    ));
    tokio::time::timeout(Duration::from_secs(1), blocked.notified())
        .await
        .unwrap();
    assert_eq!(pulls.load(Ordering::SeqCst), BLOCKED_DELTAS);
    assert_eq!(host.evidence().offers.len(), 0);
    drop(stream);
    host.wait_for_reports(1).await;
    assert_eq!(recovery.read().0.records.len(), 1);
    assert!(!parent.is_cancelled());
    assert_eq!(observer.post.load(Ordering::SeqCst), 0);
}

#[tokio::test(start_paused = true)]
async fn cancelled_reporting_continues_the_same_inflight_offer_with_a_five_second_shield() {
    for release in [true, false] {
        let host = TestHost::new(Arc::new(TestModel::new()));
        let (bindings, cancellation) = host.bindings();
        host.pause_next_report();
        let agent = text_agent();
        let stream = agent.run(input()).host(bindings).stream();
        let recovery = stream.usage_recovery();
        let task = tokio::spawn(drain(stream));
        host.wait_for_reports(1).await;
        cancellation.cancel();
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_millis(4_999)).await;
        assert!(!task.is_finished());
        if release {
            host.release_report();
        } else {
            tokio::time::advance(Duration::from_millis(1)).await;
        }
        let (_, result) = task.await.unwrap();
        assert_eq!(result.outcome.disposition(), &RunDisposition::Cancelled);
        assert_eq!(host.evidence().offers.len(), 1);
        assert_eq!(recovery.read().1.unconfirmed.is_none(), release);
        assert_eq!(result.pending_usage.cleanup.is_empty(), release);
        assert!(result.post_run.is_none());
    }
}

#[tokio::test]
async fn lost_ack_is_reconciled_before_a_later_delta_without_repeating_model_work() {
    let host = TestHost::new(Arc::new(TestModel::new()));
    host.lose_next_ack();
    let contract = OutputContract::new(
        OutputSchema::Text,
        |_| Ok(()),
        |()| Err(error("business", ErrorKind::OutputOrLimit)),
        |()| None,
    );
    let agent = AgentBuilder::new("lost-ack")
        .max_output_retries(1)
        .output(contract)
        .unpriced()
        .build()
        .unwrap();
    let result = agent.run(input()).host(host.bindings().0).await.unwrap();
    assert_eq!(failed(&result).code, "business");
    assert_eq!(result.pending_usage.unconfirmed, None);
    let evidence = host.evidence();
    assert_eq!(evidence.offers.len(), 2);
    assert_eq!(
        evidence.offers[1].after_sequence,
        evidence.offers[0].scope.sequence
    );
    assert_eq!(evidence.admissions.len(), 2);
}

fn native_search() -> Vec<Step> {
    let native = [
        Step::Emit(ProviderEvent::Usage(usage(1, Some(5), Some(2)))),
        Step::Emit(ProviderEvent::PartStart {
            id: 2,
            kind: PartKind::NativeCall {
                kind: "search".into(),
                provider_call_id: "native-call".into(),
            },
        }),
        Step::Emit(ProviderEvent::PartEnd {
            id: 2,
            value: Some(PartValue::Json(json!({"hidden": "argument"}))),
        }),
        Step::Emit(ProviderEvent::PartStart {
            id: 3,
            kind: PartKind::NativeResult {
                call: 2,
                provider_call_id: "native-call".into(),
            },
        }),
        Step::Emit(ProviderEvent::PartEnd {
            id: 3,
            value: Some(PartValue::Json(json!({"hidden": "result"}))),
        }),
        finish(FinishReason::Stop),
    ];
    text("good answer").into_iter().chain(native).collect()
}

#[tokio::test]
async fn offered_native_search_accepts_matching_evidence_and_respects_host_limits() {
    use owlagent_harness::run::{ContextBudget, ModelSettingsPatch, RequestContext};
    let mut profile = owlagent_model::testing::fixture_profile();
    profile.capabilities.native_tools = owlagent_model::Support::Yes;
    profile.capabilities.native_tool_kinds = Some(BTreeSet::from(["search".into()]));
    let model = Arc::new(ScriptedModel::from_steps([native_search()]).with_profile(profile));
    let host = TestHost::new(model.clone());
    let agent = AgentBuilder::new("native-search")
        .native_tool("web", "search", json!({}))
        .model_settings(ModelSettingsPatch {
            parallel_tools: Some(true),
            max_output_tokens: Some(200),
            ..Default::default()
        })
        .unpriced()
        .build()
        .unwrap();
    let result = agent
        .run(input())
        .overrides(RunOverrides {
            settings: ModelSettingsPatch {
                parallel_tools: Some(false),
                ..Default::default()
            },
            ..Default::default()
        })
        .host(
            host.bindings()
                .0
                .allow_native_tool("search")
                .with_request_context(RequestContext {
                    budget: Some(ContextBudget::Tokens {
                        reserve_output: 150,
                        estimate: Arc::new(|_| Ok(1)),
                        limit: Some(500),
                    }),
                    ..Default::default()
                })
                .restrict_host_limits(&RunLimits {
                    budget: BudgetLimits {
                        output_tokens: Some(100),
                        ..Default::default()
                    },
                    ..Default::default()
                }),
        )
        .await
        .unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
    assert_eq!(result.pending_usage.native_effects, []);
    assert_eq!(result.into_output().unwrap(), "good answer");
    let received = model.received();
    let sent = &received[0].0;
    assert_eq!(sent.settings().parallel_tools, Some(false));
    assert_eq!(sent.settings().max_output_tokens, Some(100));
    assert!(
        matches!(sent.tools(), [owlagent_model::ToolDefinition::Native { kind, .. }] if kind == "search")
    );
}

#[tokio::test]
async fn unoffered_native_activity_retains_provider_evidence_without_accepting() {
    let host = TestHost::new(Arc::new(ScriptedModel::from_steps([native_search()])));
    let result = text_agent()
        .run(input())
        .host(host.bindings().0)
        .await
        .unwrap();
    assert_eq!(failed(&result).code, "unsupported_tool_surface");
    assert_ne!(
        failed(&result).effect,
        Some(EffectDisposition::NotDispatched)
    );
    assert!(result.pending_usage.native_effects[0].result_observed);
    assert_eq!(result.public_history.messages.len(), 1);
    assert_eq!(host.evidence().admissions.len(), 1);
}

#[tokio::test]
async fn tool_stop_and_nonbusiness_terminal_reasons_never_validate_or_retry() {
    for (reason, code) in [
        (FinishReason::ToolRequest, "unsupported_tool_surface"),
        (FinishReason::OutputLimit, "model_output_limit"),
        (FinishReason::ContextExhausted, "model_context_exhausted"),
        (FinishReason::Filtered, "model_filtered"),
        (FinishReason::Failure, "model_generation_failed"),
    ] {
        let model = ScriptedModel::from_steps([text("good answer")
            .into_iter()
            .chain([finish(reason)])
            .collect()]);
        let host = TestHost::new(Arc::new(model));
        let agent = AgentBuilder::new("business")
            .max_output_retries(3)
            .unpriced()
            .output(OutputContract::new(
                OutputSchema::Text,
                |_| -> Result<(), SafeFailure> { panic!("must not validate") },
                |()| Ok(()),
                |()| None,
            ))
            .build()
            .unwrap();
        let result = agent.run(input()).host(host.bindings().0).await.unwrap();
        assert_eq!(failed(&result).code, code);
        assert_eq!(host.evidence().admissions.len(), 1);
    }
}

#[tokio::test]
async fn provider_suspension_keeps_its_hold_and_private_recovery_evidence() {
    let steps = vec![
        Step::Emit(ProviderEvent::Usage(usage(1, Some(9), Some(2)))),
        Step::Emit(ProviderEvent::Suspended(SuspensionRequirements {
            predecessor: "provider-response".into(),
            continuation: "private".into(),
        })),
    ];
    let host = TestHost::new(Arc::new(ScriptedModel::from_steps([steps])));
    let (_, result) = drain(text_agent().run(input()).host(host.bindings().0).stream()).await;
    assert_eq!(result.outcome.disposition(), &RunDisposition::Suspended);
    assert_eq!(result.usage.tokens.input_tokens, Some(9));
    let suspension = result.pending_usage.suspension().unwrap();
    assert_eq!(suspension.requirements().continuation, "private");
    assert_eq!(result.pending_usage.holds[0].call_id, *suspension.call_id());
    assert!(matches!(
        host.evidence().holds.get(suspension.call_id()),
        Some(owlagent_model::BudgetDisposition::PreserveSuspended)
    ));
}

#[tokio::test]
async fn host_cancel_and_drain_returns_one_cancelled_terminal_and_no_post_run() {
    let (mut barrier, waiter) = StepBarrier::pair();
    let steps = text("visible prefix")
        .into_iter()
        .chain([
            Step::Emit(ProviderEvent::Usage(usage(1, Some(5), Some(1)))),
            Step::Pause(waiter),
            finish(FinishReason::Stop),
        ])
        .collect();
    let host = TestHost::new(Arc::new(ScriptedModel::from_steps([steps])));
    let (bindings, token) = host.bindings();
    let (builder, _) = owners(None, true);
    let task = tokio::spawn(drain(
        builder
            .build()
            .unwrap()
            .run(input())
            .host(bindings)
            .stream(),
    ));
    barrier.arrived().await.unwrap();
    token.cancel();
    let (_, result) = task.await.unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Cancelled);
    assert!(result.post_run.is_none());
    assert_eq!(result.usage.tokens.input_tokens, Some(5));
    assert!(
        matches!(result.public_history.messages.last(), Some(Message::Response(response)) if response.status == ResponseStatus::InterruptedPrefix)
    );
}

#[tokio::test]
async fn required_terminal_rejection_classifies_all_outcomes_after_cleanup() {
    for case in ["completed", "suspended", "failed", "cancelled"] {
        let (mut barrier, waiter) = StepBarrier::pair();
        let steps = match case {
            "suspended" => vec![
                Step::Emit(ProviderEvent::Usage(usage(1, Some(9), Some(2)))),
                Step::Emit(ProviderEvent::Suspended(SuspensionRequirements {
                    predecessor: "prior".into(),
                    continuation: "private".into(),
                })),
            ],
            "cancelled" => text("prefix")
                .into_iter()
                .chain([Step::Pause(waiter)])
                .collect(),
            _ => text("accepted")
                .into_iter()
                .chain([finish(FinishReason::Stop)])
                .collect(),
        };
        let host = TestHost::new(Arc::new(ScriptedModel::from_steps([steps])));
        let checkpoints = host.checkpoints();
        checkpoints.fault_next(BoundaryKind::Terminal, CutFault::Reject);
        let (bindings, cancellation) = host.checkpoint_bindings();
        let config = HostConfiguration {
            required_boundaries: [BoundaryKind::Terminal].into_iter().collect(),
            ..HostConfiguration::default()
        };
        let (builder, owner) = owners((case == "failed").then_some("attempt_exit"), true);
        let stream = builder
            .build()
            .unwrap()
            .run(input())
            .host(bindings.replace_host_configuration(config))
            .stream();
        let task = tokio::spawn(drain(stream));
        if case == "cancelled" {
            barrier.arrived().await.unwrap();
            cancellation.cancel();
        }
        let (_, result) = task.await.unwrap();
        let cut = result.checkpoint.latest_candidate().unwrap();
        let Frontier::Terminal {
            disposition,
            cleanup,
        } = &cut.state().frontier
        else {
            panic!("last offer must be a Terminal");
        };
        match case {
            "completed" => assert_eq!(*disposition, RunDisposition::Completed),
            "suspended" => {
                assert_eq!(*disposition, RunDisposition::Suspended);
                assert!(cut.state().history_evidence.is_some());
                assert!(result.pending_usage.suspension().is_some());
            }
            "failed" => assert!(
                matches!(disposition, RunDisposition::Failed(f) if f.code == "attempt_exit")
            ),
            _ => assert_eq!(*disposition, RunDisposition::Cancelled),
        }
        assert!(
            cleanup
                .iter()
                .all(|issue| issue.owner.as_str() != "owlagent.checkpoint")
        );
        assert!(
            result
                .outcome
                .cleanup_issues()
                .iter()
                .any(|issue| { issue.owner.as_str() == "owlagent.checkpoint" && issue.required })
        );
        assert!(result.output.is_none() && result.public_view.is_none());
        if case == "cancelled" {
            assert_eq!(*result.outcome.disposition(), RunDisposition::Cancelled);
            assert!(result.post_run.is_none());
        } else {
            assert_eq!(
                failed(&result).code,
                if case == "failed" {
                    "attempt_exit"
                } else {
                    "checkpoint_rejected"
                }
            );
            assert!(result.post_run.is_some());
        }
        assert_eq!(owner.post.load(Ordering::SeqCst), 0);
        assert_eq!(
            checkpoints
                .offers()
                .iter()
                .filter(|id| *id == cut.cut_id())
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn panic_in_the_producer_truncates_instead_of_inventing_a_terminal() {
    let fixture = FunctionModel::new(|_, _| {
        futures_util::stream::poll_fn(
            |_| -> std::task::Poll<Option<owlagent_model::ProviderEvent>> {
                panic!("injected producer panic");
            },
        )
    });
    let host = TestHost::new(Arc::new(fixture));
    let result = text_agent().run(input()).host(host.bindings().0).await;
    assert!(matches!(result, Err(owlagent_harness::StreamTruncated)));
    assert_eq!(host.evidence().abandoned.len(), 1);
}

#[tokio::test]
async fn display_sees_reported_usage_in_full_reporter_mode() {
    let host = TestHost::new(Arc::new(TestModel::new())).with_reporting(TestReporting::Full);
    let mut stream = text_agent().run(input()).host(host.bindings().0).stream();
    let mut report_seen = false;
    while let Some(event) = stream.next().await {
        match event {
            RunEvent::Observation {
                observation: RunObservation::UsageReport(chunk),
                ..
            } => {
                assert_eq!(
                    host.evidence().snapshots[&chunk.scope.usage_id].scope,
                    chunk.scope
                );
                assert_eq!(chunk.records.len(), 1);
                report_seen = true;
            }
            RunEvent::Result(event) => assert_eq!(event.result.pending_usage.unconfirmed, None),
            RunEvent::Observation { .. } => {}
        }
    }
    assert!(report_seen);
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one exact catalog exercises valuation and integration"
)]
async fn pinned_catalog_uses_explicit_served_tier_and_declines_uncovered_modality() {
    use owlagent_core::{
        DimensionTariff, HostTariffCatalog, ModalityUsage, ModelCostInput, ModelCostQuote,
        PricingBand, PricingDecline, PricingMatcher, PricingRuleFamily, PricingTier, ServiceTier,
        UsageCounter,
    };
    use owlagent_harness::composition::{CatalogModelCostCapability, NoModelCostCapability};
    use time::OffsetDateTime;

    let band = |rule_id: &str| PricingBand {
        rule_id: rule_id.into(),
        max_input_tokens: None,
        unit_divisor: std::num::NonZeroU64::MIN,
        currency: owlagent_core::CurrencyCode::default(),
        rounding: None,
        tariffs: [UsageCounter::Input, UsageCounter::Output]
            .into_iter()
            .map(|counter| (counter, DimensionTariff::Rate("1".parse().unwrap())))
            .chain(
                [
                    UsageCounter::CacheRead,
                    UsageCounter::CacheWrite,
                    UsageCounter::Reasoning,
                    UsageCounter::InputOther,
                    UsageCounter::OutputAudio,
                    UsageCounter::OutputOther,
                ]
                .into_iter()
                .map(|counter| (counter, DimensionTariff::Included)),
            )
            .collect(),
    };
    let origin = owlagent_model::testing::fixture_profile().route.origin;
    let catalog = HostTariffCatalog::new(
        "frozen".into(),
        vec![PricingRuleFamily {
            matcher: PricingMatcher {
                provider: Some("testing".into()),
                model: Some("test-model".into()),
                route: Some(origin.clone()),
            },
            effective_from: OffsetDateTime::UNIX_EPOCH,
            effective_until: None,
            tiers: vec![
                PricingTier {
                    service_tier: None,
                    bands: vec![band("default")],
                },
                PricingTier {
                    service_tier: Some(ServiceTier::new("priority")),
                    bands: vec![band("priority")],
                },
            ],
        }],
    );
    let agent = AgentBuilder::new("priced")
        .output(OutputContract::text())
        .capability_arc(Arc::new(CatalogModelCostCapability::new(Arc::new(catalog))))
        .build()
        .unwrap();
    let mut quote = ModelCostInput {
        selected_model_id: Some("test-model".into()),
        provider: "testing".into(),
        model: "test-model".into(),
        origin,
        request_start: OffsetDateTime::UNIX_EPOCH,
        response_at: OffsetDateTime::UNIX_EPOCH,
        usage: Usage {
            input_tokens: Some(10),
            output_tokens: Some(2),
            input_modalities: ModalityUsage {
                audio_tokens: Some(0),
                other_tokens: Some(0),
            },
            ..Usage::default()
        },
        price_context: owlagent_core::PriceContext::from_service_tier(ServiceTier::new("priority"))
            .unwrap(),
    };
    assert!(
        matches!(agent.definition().evaluate_cost(&quote), ModelCostQuote::Applied { matched_rule_id, .. } if matched_rule_id == "priority")
    );
    quote
        .price_context
        .insert("service_tier", "unknown")
        .unwrap();
    assert!(matches!(
        agent.definition().evaluate_cost(&quote),
        ModelCostQuote::Declined {
            reason: PricingDecline::UnknownTier,
            ..
        }
    ));
    quote.price_context = owlagent_core::PriceContext::default();
    quote.usage.input_modalities.audio_tokens = Some(1);
    assert!(matches!(
        agent.definition().evaluate_cost(&quote),
        ModelCostQuote::Declined {
            reason: PricingDecline::UnpricedUsage,
            ..
        }
    ));
    let disabled = AgentBuilder::new("disabled")
        .output(OutputContract::text())
        .capability_arc(Arc::new(NoModelCostCapability::new()))
        .build()
        .unwrap();
    assert_eq!(
        disabled.definition().evaluate_cost(&quote),
        ModelCostQuote::Disabled
    );

    let metered = UsageUpdate {
        position: 1,
        mode: UsageUpdateMode::Cumulative,
        usage: RequestUsage {
            counts: quote.usage,
            issues: Vec::new(),
        },
    };
    let model = TestModel::new().usage(vec![metered]);
    let result = agent
        .run(input())
        .host(TestHost::new(Arc::new(model)).bindings().0)
        .await
        .unwrap();
    assert!(result.output.is_some());
    assert!(matches!(
        result.usage_snapshot.records[0].valuation,
        ModelCostQuote::Declined {
            reason: PricingDecline::UnpricedUsage,
            ..
        }
    ));
}

#[tokio::test]
async fn a_failed_or_mismatched_required_ack_cannot_advance_or_fund_a_retry() {
    use owlagent_core::{ModelUsageRecord, RunId, UsageId, UsageScope};
    use owlagent_harness::usage::{UsageAck, UsageDeltaReporter};
    struct WrongAck(usize);
    impl UsageDeltaReporter for WrongAck {
        fn report_delta(
            &self,
            writer: RunId,
            after_sequence: u64,
            scope: UsageScope,
            _: Vec<ModelUsageRecord>,
        ) -> BoxFuture<'_, Result<UsageAck, SafeFailure>> {
            let mut ack = UsageAck {
                writer,
                after_sequence,
                scope,
            };
            match self.0 {
                0 => ack.writer = RunId::new("wrong-writer"),
                1 => ack.scope.usage_id = UsageId::new("wrong-scope"),
                2 => ack.after_sequence += 1,
                _ => ack.scope.sequence -= 1,
            }
            Box::pin(std::future::ready(Ok(ack)))
        }
    }
    for mismatch in 0..4 {
        let host = TestHost::new(Arc::new(TestModel::new())).with_reporting(TestReporting::None);
        let bindings = host
            .bindings()
            .0
            .with_usage_delta_reporter(Arc::new(WrongAck(mismatch)))
            .replace_host_configuration(HostConfiguration {
                require_usage_reporting: true,
                ..Default::default()
            });
        let calls = Arc::new(AtomicUsize::new(0));
        let validator_calls = calls.clone();
        let agent = AgentBuilder::new("required-ack")
            .max_output_retries(1)
            .unpriced()
            .output(OutputContract::new(
                OutputSchema::Text,
                |_| Ok(()),
                move |()| {
                    validator_calls.fetch_add(1, Ordering::SeqCst);
                    Err(error("business", ErrorKind::OutputOrLimit))
                },
                |()| None,
            ))
            .build()
            .unwrap();
        let result = agent.run(input()).host(bindings).await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(failed(&result).code, "usage_report_failed");
        assert_eq!(result.pending_usage.acknowledged_through, 0);
        assert_eq!(
            result.pending_usage.unconfirmed,
            Some((0, result.usage_snapshot.scope.sequence))
        );
        assert!(result.output.is_none());
        assert_eq!(host.evidence().admissions.len(), 1);
    }
}

#[tokio::test]
async fn measured_usage_beyond_the_limit_is_retained_in_full() {
    let host = TestHost::new(Arc::new(TestModel::new().usage(vec![usage(
        1,
        Some(19),
        Some(13),
    )])));
    let overrides = RunOverrides {
        limits: RunLimits {
            budget: BudgetLimits {
                input_tokens: Some(7),
                ..BudgetLimits::default()
            },
            ..RunLimits::default()
        },
        ..RunOverrides::default()
    };
    let result = text_agent()
        .run(input())
        .overrides(overrides)
        .host(host.bindings().0)
        .await
        .unwrap();
    assert_eq!(failed(&result).code, "usage_limit_exceeded");
    assert_eq!(
        failed(&result).retry_hint,
        Some(RetryHint::DependencyChange)
    );
    assert_eq!(result.usage.tokens.input_tokens, Some(19));
    assert_eq!(result.usage.tokens.total_tokens(), Some(32));
    assert_eq!(host.evidence().admissions.len(), 1);
}

#[tokio::test]
async fn real_host_cancel_during_admission_preserves_unknown_hold_without_counting_a_request() {
    use owlagent_model::{AdmittedGeneration, GenerationAdmission, GenerationAdmissionRequest};
    struct Check(tokio::sync::Notify);
    impl GenerationAdmission for Check {
        fn admit(
            &self,
            _: GenerationAdmissionRequest,
        ) -> BoxFuture<'_, Result<AdmittedGeneration, SafeFailure>> {
            Box::pin(async {
                self.0.notify_one();
                std::future::pending().await
            })
        }
    }
    let check = Arc::new(Check(tokio::sync::Notify::new()));
    let host = TestHost::new(Arc::new(TestModel::new()));
    let (bindings, token) = host.bindings();
    let bindings = bindings.with_generation_admission(check.clone());
    let task = tokio::spawn(text_agent().run(input()).host(bindings).stream().collect());
    check.0.notified().await;
    token.cancel();
    let result = task.await.unwrap().unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Cancelled);
    assert_eq!(result.usage.requests, 0);
    assert_eq!(result.pending_usage.unfenced.len(), 1);
    assert!(result.pending_usage.unfenced[0].1.is_none());
}

#[tokio::test]
async fn full_queue_cancel_can_settle_before_consumer_drains_queued_events() {
    use owlagent_harness::steering::{DeliveryEvidence, HandoffMode, SteeringOptions};

    let (model, blocked, pulls) = backpressured_model(false);
    let host = TestHost::new(Arc::new(model));
    let (bindings, token) = host.bindings();
    let (builder, _) = owners(None, true);
    let mut stream = builder
        .build()
        .unwrap()
        .run(input())
        .host(bindings)
        .stream();
    assert!(matches!(
        stream.next().await,
        Some(RunEvent::Observation {
            observation: RunObservation::RunStarted,
            ..
        })
    ));
    tokio::time::timeout(Duration::from_secs(1), blocked.notified())
        .await
        .unwrap();
    assert_eq!(pulls.load(Ordering::SeqCst), BLOCKED_DELTAS);
    let handle = stream.steering();
    let offer = steering::offer("full-queue", HandoffMode::Queued);
    let guard_calls = AtomicUsize::new(0);
    let receipt = handle
        .submit(offer.clone(), SteeringOptions::default(), |_| {
            guard_calls.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
        .await
        .unwrap();
    token.cancel();
    host.wait_for_reports(1).await;
    assert_eq!(
        handle.delivery(&receipt.input.source, &receipt.submission_id),
        DeliveryEvidence::Pending(receipt.clone())
    );
    assert_eq!(
        handle
            .submit(offer, SteeringOptions::default(), |_| panic!(
                "lost receipt runs no guard"
            ))
            .await
            .unwrap(),
        receipt
    );
    assert_eq!(guard_calls.load(Ordering::SeqCst), 1);
    let mut last = 1;
    let mut terminal = false;
    while let Some(event) = stream.next().await {
        last += 1;
        match event {
            RunEvent::Observation { header, .. } => assert_eq!(header.sequence, last),
            RunEvent::Result(event) => {
                assert_eq!(event.header.sequence, last);
                assert_eq!(
                    event.result.outcome.disposition(),
                    &RunDisposition::Cancelled
                );
                assert_eq!(event.result.usage.requests, 1);
                assert!(event.result.post_run.is_none());
                terminal = true;
            }
        }
    }
    assert!(terminal);
}

#[tokio::test]
async fn cancellation_during_outer_exit_keeps_inner_cleanup_as_a_diagnostic() {
    use owlagent_model::CancellationToken;
    struct CancelOnStepExit {
        id: CapabilityId,
        host: CancellationToken,
    }
    impl Capability for CancelOnStepExit {
        fn id(&self) -> &CapabilityId {
            &self.id
        }
        fn bind(
            self: std::sync::Arc<Self>,
            _: owlagent_harness::run::BindContext<'_>,
        ) -> Result<owlagent_harness::capability::Binding, owlagent_core::SafeFailure> {
            Ok(owlagent_harness::capability::Binding::default().with_hooks(self))
        }
    }
    impl owlagent_harness::capability::BoundCapability for CancelOnStepExit {
        fn observe<'a>(
            &'a self,
            _: owlagent_harness::capability::RunView<'a>,
            fact: &'a owlagent_harness::capability::RunFact,
        ) -> owlagent_harness::capability::HookFuture<'a, ()> {
            if !matches!(
                fact,
                owlagent_harness::capability::RunFact::AttemptFinished(_)
            ) {
                return Box::pin(async { Ok(()) });
            }
            Box::pin(std::future::ready(Err(error(
                "attempt_cleanup_failed",
                ErrorKind::CapabilityOrLifecycle,
            ))))
        }
        fn wrap_step<'a>(
            &'a self,
            c: owlagent_harness::capability::Call<'a, owlagent_harness::capability::StepDraft>,
        ) -> owlagent_harness::capability::HookFuture<'a> {
            Box::pin(async move {
                let result = c.proceed().await;
                self.host.cancel();
                result
            })
        }
    }
    let host = TestHost::new(Arc::new(TestModel::new()));
    let (bindings, token) = host.bindings();
    let agent = AgentBuilder::new("cleanup")
        .unpriced()
        .output(OutputContract::new(
            OutputSchema::Text,
            |_| -> Result<(), SafeFailure> {
                panic!("required attempt cleanup must block validation");
            },
            |()| Ok(()),
            |()| None,
        ))
        .capability_arc(Arc::new(CancelOnStepExit {
            id: CapabilityId::new("cancel"),
            host: token,
        }))
        .build()
        .unwrap();
    let result = agent.run(input()).host(bindings).await.unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Cancelled);
    assert_eq!(
        result.pending_usage.cleanup[0].failure.code,
        "attempt_cleanup_failed"
    );
    assert!(result.output.is_none());
}

#[path = "run_driver/google_media.rs"]
mod google_media;
#[path = "run_driver/review.rs"]
mod review;
#[path = "run_driver/steering.rs"]
mod steering;

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "compare route admission and the same media across disclosure domains"
)]
async fn file_understanding_uses_its_reader_route_before_content_filter_and_rechecks_disclosure() {
    use owlagent_core::{BytesValue, MediaSource, ModelUsageSource};
    use owlagent_harness::capability::media::{
        ContentFilter, FileMediaReader, FileUnderstanding, MediaKind, MediaProjection,
    };
    use owlagent_harness::{
        testing::TestExecution,
        tools::{Tool, ToolDeclaration},
    };
    use owlagent_model::Support;

    for (allowed, switch_scope, reads) in [(false, false, 0), (true, false, 1), (true, true, 2)] {
        let mut serving = owlagent_model::testing::fixture_profile();
        serving.capabilities.media_bytes = Support::No;
        let primary = Arc::new(
            ScriptedModel::from_steps([
                vec![
                    Step::Emit(ProviderEvent::PartStart {
                        id: 1,
                        kind: PartKind::FunctionCall {
                            name: "advance".into(),
                            provider_call_id: None,
                        },
                    }),
                    Step::Emit(ProviderEvent::PartEnd {
                        id: 1,
                        value: Some(PartValue::Arguments("{}".into())),
                    }),
                    finish(FinishReason::ToolRequest),
                ],
                Vec::from(text("answer"))
                    .into_iter()
                    .chain([finish(FinishReason::Stop)])
                    .collect(),
            ])
            .with_profile(serving),
        );
        let mut reader = owlagent_model::testing::fixture_profile();
        reader.route.model_id = "image-reader".into();
        reader.capabilities.media_bytes = Support::Yes;
        reader.capabilities.image_mime = Some(["image/png".into()].into());
        let reader = Arc::new(
            ScriptedModel::from_steps(["first description", "second description"].map(|value| {
                Vec::from(text(value))
                    .into_iter()
                    .chain([finish(FinishReason::Stop)])
                    .collect()
            }))
            .with_profile(reader),
        );
        let host = TestHost::new(primary.clone())
            .with_execution(Arc::new(TestExecution::default()), false);
        let scope = Arc::new(AtomicUsize::new(0));
        let toggle = scope.clone();
        let agent = AgentBuilder::new("reader-fixture")
            .tool(Tool::raw_standalone(
                ToolDeclaration::new("advance", json!({"type":"object"})),
                Ok::<Value, SafeFailure>,
                None,
                move |_, _| {
                    if switch_scope {
                        toggle.store(1, Ordering::Relaxed);
                    }
                    Box::pin(async { Ok(()) })
                },
                |()| Ok(Vec::new()),
            ))
            .output(OutputContract::text())
            .unpriced()
            .build()
            .unwrap();
        let mut input = input();
        input.content.push(Content::Image {
            media_type: "image/png".into(),
            source: MediaSource::Bytes(BytesValue::Inline(bytes::Bytes::from_static(
                b"fixture image",
            ))),
            detail: None,
        });
        let bindings = host
            .bindings()
            .0
            .with_media_projection(MediaProjection {
                file_understanding: Some(FileUnderstanding::default()),
                content: ContentFilter {
                    accepted_media: Some(BTreeSet::new()),
                    lossy: true,
                    ..Default::default()
                },
                ..Default::default()
            })
            .with_file_media_understanding(
                MediaKind::Image,
                FileMediaReader {
                    model: owlagent_harness::run::ModelBinding::new(
                        reader.clone(),
                        owlagent_harness::run::EgressPolicy::LocalOnly,
                    ),
                    authorize: Arc::new(move |_, _| {
                        allowed.then(|| format!("tenant-{}", scope.load(Ordering::Relaxed)))
                    }),
                },
            );
        let result = agent.run(input).host(bindings).await.unwrap();
        if allowed {
            assert_eq!(reader.received().len(), reads);
            let requests = primary.received();
            assert_eq!(requests.len(), 2);
            let first = serde_json::to_string(requests[0].0.history()).unwrap();
            let second = serde_json::to_string(requests[1].0.history()).unwrap();
            assert!(first.contains("first description"));
            assert!(second.contains(if switch_scope {
                "second description"
            } else {
                "first description"
            }));
            assert_eq!(second.contains("first description"), !switch_scope);
            assert_eq!(
                result
                    .usage_snapshot
                    .records
                    .iter()
                    .filter(|record| record.source == ModelUsageSource::MediaUnderstanding)
                    .map(|record| record.selected_model_id.as_deref())
                    .collect::<Vec<_>>(),
                vec![Some("image-reader"); reads]
            );
        } else {
            assert_eq!(failed(&result).code, "media_disclosure_denied");
            assert!(reader.received().is_empty());
            assert!(primary.received().is_empty());
        }
    }
}
