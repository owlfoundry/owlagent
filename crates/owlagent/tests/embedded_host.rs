//! Exercise the base SDK through the ordinary Model and tool admission boundaries.
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use owlagent::{BoxFuture, PermissionMode, collect_host_toolset_instructions_from_declarations};

#[test]
fn embedded_host_can_collect_instructions_from_public_declarations() {
    let mut allowed =
        owlagent::ToolDeclaration::new("allowed", serde_json::json!({"type":"object"}));
    allowed.presentation.instructions = Some("Use the public host tool first.".into());
    let mut denied = allowed.clone();
    denied.presentation.instructions = Some("Do not expose this instruction.".into());
    let declarations = [
        (&allowed, PermissionMode::Allow),
        (&allowed, PermissionMode::Ask),
        (&denied, PermissionMode::Deny),
    ];
    let plain = collect_host_toolset_instructions_from_declarations(declarations, false);
    assert_eq!(plain, ["Use the public host tool first."]);
    let with_search = collect_host_toolset_instructions_from_declarations(declarations, true);
    assert_eq!(&with_search[..1], plain);
    assert_eq!(with_search.len(), 2);
}
use owlagent::{
    Agent, CancellationToken, EmbeddedHost, Model, ModelBinding, RunInput, Tool, ToolCallContext,
    Toolset,
    core::{CallDisposition, Content, Message, ProviderOrigin, RequestPart},
    harness::{
        composition::OutputCandidate,
        run::{EgressPolicy, RunLimits, RunOverrides, RunResultView},
        tools::{ExternalContract, ExternalDelivery, ToolDeclaration},
    },
    model::{
        DispatchStream, EstablishError, FinishReason, GenerationAdmission, ModelCapabilities,
        ModelProfile, ModelRoute, ModelStream, ModelStreamRequest, PartKind, PartValue,
        ProviderEvent, Support, Transport, establish,
    },
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Debug, Deserialize, Serialize, JsonSchema, PartialEq)]
struct Answer {
    count: u32,
    private: String,
}

#[derive(Deserialize, Serialize, JsonSchema)]
struct Arguments {
    #[schemars(range(min = 1))]
    count: u32,
}

struct Script {
    profile: ModelProfile,
    calls: Vec<(&'static str, &'static str)>,
    expected_tools: Vec<&'static str>,
    expected_results: Vec<Option<Content>>,
    output: Value,
}

impl Script {
    fn new(output: Value) -> Self {
        Self {
            profile: ModelProfile {
                route: ModelRoute {
                    scope: "local-test".into(),
                    dialect: "local".into(),
                    model_id: "script".into(),
                    origin: ProviderOrigin {
                        adapter: "fixture".into(),
                        api_family: "local".into(),
                        endpoint_or_deployment: "in-process".into(),
                        account: None,
                        model: None,
                        session: None,
                    },
                },
                capabilities: ModelCapabilities {
                    in_memory: Support::Yes,
                    function_tools: Support::Yes,
                    parallel_tools: Support::Yes,
                    native_json_schema: Support::Yes,
                    ..ModelCapabilities::default()
                },
            },
            calls: Vec::new(),
            expected_tools: Vec::new(),
            expected_results: Vec::new(),
            output,
        }
    }

    fn binding(self) -> ModelBinding<'static> {
        ModelBinding::new(Arc::new(self), EgressPolicy::LocalOnly)
    }
}

impl Model for Script {
    fn profile(&self) -> &ModelProfile {
        &self.profile
    }

    fn stream<'a>(
        &'a self,
        request: ModelStreamRequest,
        admission: &'a dyn GenerationAdmission,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ModelStream, EstablishError>> {
        Box::pin(establish(
            &self.profile,
            request,
            admission,
            cancel,
            Transport::InMemory,
            move |dispatch| async move {
                assert_eq!(
                    dispatch
                        .prepared
                        .tools()
                        .iter()
                        .map(owlagent::model::ToolDefinition::name)
                        .collect::<Vec<_>>(),
                    self.expected_tools
                );
                let mut events = Vec::new();
                let calls = if let Some(Message::Request(request)) =
                    dispatch.prepared.history().messages.last()
                {
                    request
                        .parts
                        .iter()
                        .filter_map(|part| match part {
                            RequestPart::ToolReturn(reply) => Some(reply),
                            _ => None,
                        })
                        .collect::<Vec<_>>()
                } else {
                    Vec::new()
                };
                let reason = if !self.calls.is_empty() && calls.is_empty() {
                    for (ordinal, (name, arguments)) in self.calls.iter().enumerate() {
                        let id = u32::try_from(ordinal).unwrap();
                        events.push(ProviderEvent::PartStart {
                            id,
                            kind: PartKind::FunctionCall {
                                name: (*name).into(),
                                provider_call_id: Some(format!("call-{ordinal}")),
                            },
                        });
                        events.push(ProviderEvent::PartEnd {
                            id,
                            value: Some(PartValue::Arguments((*arguments).into())),
                        });
                    }
                    FinishReason::ToolRequest
                } else {
                    assert_eq!(calls.len(), self.expected_results.len());
                    for (reply, expected) in calls.into_iter().zip(&self.expected_results) {
                        if let Some(expected) = expected {
                            assert_eq!(reply.disposition, CallDisposition::Returned);
                            assert_eq!(&reply.content, std::slice::from_ref(expected));
                        } else {
                            assert!(!matches!(reply.disposition, CallDisposition::Returned));
                        }
                    }
                    events.push(ProviderEvent::PartStart {
                        id: 0,
                        kind: PartKind::Structured {
                            role: "output".into(),
                        },
                    });
                    events.push(ProviderEvent::PartEnd {
                        id: 0,
                        value: Some(PartValue::Json(self.output.clone())),
                    });
                    FinishReason::Stop
                };
                events.push(ProviderEvent::Finished {
                    reason,
                    safe_detail: None,
                });
                Ok(DispatchStream::new(
                    Box::pin(futures_util::stream::iter(events)),
                    Transport::InMemory,
                ))
            },
        ))
    }
}

struct Dependencies {
    entered: tokio::sync::Barrier,
    contexts: Mutex<Vec<ToolCallContext>>,
}

#[tokio::test]
async fn embedded_typed_tools_get_distinct_effect_identity_for_concurrent_equal_arguments() {
    let context_owner = Arc::new(Dependencies {
        entered: tokio::sync::Barrier::new(2),
        contexts: Mutex::default(),
    });
    let typed = Tool::with_context(
        "lookup",
        "Look up a value",
        |deps: Arc<Arc<Dependencies>>, args: Arguments, ctx| async move {
            deps.contexts.lock().unwrap().push(ctx);
            deps.entered.wait().await;
            args.count.to_string()
        },
    );
    let tools = Toolset::new().tool(typed);
    let agent = Agent::builder("embedded")
        .deps::<Arc<Dependencies>>()
        .toolset(tools)
        .output_json::<Answer>()
        .build()
        .unwrap();
    let mut script = Script::new(json!({"count": 2, "private": "private-value"}));
    script.calls = vec![
        ("lookup", r#"{"count":2}"#),
        ("lookup", r#"{"count":2}"#),
        ("lookup", r#"{"count":0}"#),
    ];
    script.expected_tools = vec!["lookup"];
    script.expected_results = vec![
        Some(Content::Text("2".into())),
        Some(Content::Text("2".into())),
    ];
    let deadline = Instant::now() + Duration::from_secs(10);
    let result = agent
        .run(RunInput::text("look up twice"))
        .deps(context_owner.clone())
        .overrides(RunOverrides {
            limits: RunLimits {
                deadline: Some(deadline),
                ..RunLimits::default()
            },
            ..RunOverrides::default()
        })
        .embedded(EmbeddedHost::new(script.binding()))
        .await
        .unwrap();
    assert!(matches!(result.view(), RunResultView::Completed(Some(_))));
    assert!(result.public_view.is_none());
    assert_eq!(result.into_output().unwrap().private, "private-value");
    let contexts = context_owner.contexts.lock().unwrap();
    assert_eq!(contexts.len(), 2);
    assert_ne!(contexts[0].operation_id(), contexts[1].operation_id());
    assert_eq!(
        contexts
            .iter()
            .map(|ctx| ctx.occurrence().call.ordinal)
            .collect::<BTreeSet<_>>(),
        [0, 1].into()
    );
    assert!(contexts.iter().all(|ctx| ctx.deadline() == Some(deadline)));
}

#[tokio::test]
async fn dynamic_local_adapter_requires_both_owner_and_original_tool_name() {
    use owlagent::{
        BindContext, Binding, BoundCapability, BoundToolset, Capability, CapabilityId, RunView,
        SafeFailure, ToolAdapter, ValidatedInvocation, harness::capability::HookFuture,
    };

    struct Echo;
    impl ToolAdapter for Echo {
        fn validate(&self, args: Value) -> Result<ValidatedInvocation, SafeFailure> {
            assert_eq!(args, json!({}));
            Ok(ValidatedInvocation::local(args, |_| {
                Box::pin(async { Ok(vec![Content::Text("echoed".into())]) })
            }))
        }
    }
    impl BoundToolset for Echo {
        fn id(&self) -> &'static str {
            "echo-tools"
        }
        fn prepare<'a>(&'a self, view: RunView<'a>) -> HookFuture<'a, Toolset> {
            assert_eq!(view.owner().as_str(), "owner");
            Box::pin(async {
                Ok(Toolset::new().tool(Tool::adapted(
                    ToolDeclaration::new("echo", json!({"type":"object"})),
                    Echo,
                )))
            })
        }
    }
    struct Catalog(CapabilityId, [Arc<dyn BoundToolset>; 1]);
    impl Capability for Catalog {
        fn id(&self) -> &CapabilityId {
            &self.0
        }
        fn bind(self: Arc<Self>, _: BindContext<'_>) -> Result<Binding, SafeFailure> {
            Ok(Binding::default().with_hooks(self))
        }
    }
    impl BoundCapability for Catalog {
        fn toolsets(self: Arc<Self>) -> Vec<Arc<dyn BoundToolset>> {
            self.1.to_vec()
        }
    }

    let agent = Agent::builder("local-source")
        .capability(Catalog(CapabilityId::new("owner"), [Arc::new(Echo)]))
        .output_json::<Answer>()
        .build()
        .unwrap();
    for (owner, name, allowed) in [
        ("other", "echo", false),
        ("owner", "other", false),
        ("owner", "echo", true),
    ] {
        let mut script = Script::new(json!({"count": 1, "private": "ok"}));
        script.calls = vec![("echo", "{}")];
        if allowed {
            script.expected_tools = vec!["echo"];
            script.expected_results = vec![Some(Content::Text("echoed".into()))];
        }
        let host = EmbeddedHost::new(script.binding()).allow_local(CapabilityId::new(owner), name);
        let result = agent
            .run("echo")
            .embedded(host)
            .await
            .unwrap()
            .into_output();
        if allowed {
            assert_eq!(result.unwrap().count, 1);
        } else {
            assert_eq!(
                result.unwrap_err().failure().unwrap().code,
                "unsupported_tool_surface"
            );
        }
    }
}

#[tokio::test]
async fn embedded_host_hides_external_tools_and_does_not_admit_forged_calls() {
    let agent = Agent::builder("restricted")
        .tool_no_args("ping", "Ping", || async { "pong" })
        .tool(Tool::external(
            ToolDeclaration::new("outside", json!({"type":"object"})),
            ExternalContract::new("outside-v1", json!({"type":"object"}), Ok, |_, _| {
                Ok(json!({}))
            }),
            ExternalDelivery::Blocking,
        ))
        .output_json_public::<Answer>()
        .build()
        .unwrap();
    let mut script = Script::new(json!({"count": 0, "private": "explicitly-public"}));
    script.calls = vec![("ping", "{}")];
    script.expected_tools = vec!["ping"];
    script.expected_results = vec![Some(Content::Text("pong".into()))];
    let result = agent
        .run("call ping")
        .embedded(script.binding())
        .await
        .unwrap();
    assert_eq!(
        result.public_view.as_ref().unwrap()["private"],
        "explicitly-public"
    );
    assert_eq!(result.into_output().unwrap().count, 0);

    for (name, args) in [("outside", "{}"), ("file_read", r#"{"path":".env"}"#)] {
        let mut script = Script::new(json!(null));
        script.calls = vec![(name, args)];
        script.expected_tools = vec!["ping"];
        let result = agent
            .run("try privileged calls")
            .embedded(script.binding())
            .await
            .unwrap();
        assert!(result.deferred.is_none());
        assert_eq!(result.execution_obligations, []);
        let incomplete = result.into_output().unwrap_err();
        let failure = incomplete.failure().unwrap();
        assert_eq!(failure.code, "unsupported_tool_surface");
        assert_eq!(
            failure.effect,
            Some(owlagent::core::EffectDisposition::NotDispatched)
        );
    }
}

#[tokio::test]
async fn schema_validation_precedes_deserialization_and_terminal_failure_retains_evidence() {
    #[derive(Deserialize, JsonSchema)]
    struct Restricted {
        #[schemars(range(min = 1))]
        _count: u32,
    }
    let agent = Agent::builder("schema")
        .output_json::<Restricted>()
        .build()
        .unwrap();
    assert!(serde_json::from_value::<Restricted>(json!({"_count":0})).is_ok());
    for value in [json!(null), json!({"_count":0})] {
        let error = agent
            .validate_output(Some(OutputCandidate::Json(value)))
            .await
            .err()
            .unwrap();
        assert_eq!(error.code, "output_validation_failed");
    }
    let result = agent
        .run("invalid output")
        .embedded(Script::new(json!({"_count":0})).binding())
        .await
        .unwrap();
    let incomplete = result.into_output().err().unwrap();
    assert_eq!(
        incomplete.failure().unwrap().code,
        "output_validation_failed"
    );
    assert!(matches!(
        incomplete.result().view(),
        RunResultView::Failed(_)
    ));
    let original = incomplete.into_result();
    // The initial candidate and both default JSON corrections retain usage evidence.
    assert_eq!(original.usage.requests, 3);
    assert_ne!(original.public_history.messages, []);
    assert_eq!(original.execution_obligations, []);
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn facade_composes_custom_capability_layers_builtins_and_owned_execution() {
    use owlagent::{
        BindContext, Binding, BoundCapability, Call, Capability, CapabilityId,
        DetectLoopsCapability, HookFuture, Inventory, LocalExecutionLimits,
        LocalToolExecutionRuntime, RunDraft, RunView, SafeFailure, ToolExecutionCapability,
        ToolsetLayer,
        harness::testing::{TestExecution, TestHost},
    };
    use std::sync::atomic::{AtomicBool, Ordering};

    struct ExportedName;
    impl ToolsetLayer for ExportedName {
        fn apply<'a>(&'a self, _: RunView<'a>, inventory: &'a mut Inventory) -> HookFuture<'a, ()> {
            Box::pin(async move {
                assert!(
                    inventory
                        .iter()
                        .any(|(_, _, d)| d.name == "tool_execution_info")
                );
                inventory.retain(|_, d| d.name == "lookup");
                let handle = inventory.iter().next().expect("local registration").0;
                inventory.rename(handle, "report")?;
                inventory.set_description(handle, "Fetch the report")?;
                assert_eq!(
                    inventory.iter().next().unwrap().2.description.as_deref(),
                    Some("Fetch the report")
                );
                Ok(())
            })
        }
    }

    struct Policy {
        id: CapabilityId,
        wrapped: AtomicBool,
    }
    impl Capability for Policy {
        fn id(&self) -> &CapabilityId {
            &self.id
        }
        fn bind(self: Arc<Self>, _: BindContext<'_>) -> Result<Binding, SafeFailure> {
            Ok(Binding::default().with_hooks(self))
        }
    }
    impl BoundCapability for Policy {
        fn wrap_run<'a>(&'a self, call: Call<'a, RunDraft>) -> HookFuture<'a> {
            self.wrapped.store(true, Ordering::Relaxed);
            call.proceed()
        }
    }

    let policy = Arc::new(Policy {
        id: CapabilityId::new("fixture.layer"),
        wrapped: AtomicBool::new(false),
    });
    let execution = Arc::new(ToolExecutionCapability::default());
    let agent = Agent::builder("facade-v03")
        .capability_arc(policy.clone())
        .tool_layer(ExportedName)
        .capability(DetectLoopsCapability::default())
        .capability_arc(execution.clone())
        .tool_no_args("lookup", "Look up the count", || async { "2" })
        .output_json::<Answer>()
        .unpriced()
        .build()
        .unwrap();
    let mut script = Script::new(json!({"count": 2, "private": "fixture"}));
    script.calls = vec![("report", "{}")];
    script.expected_tools = vec!["report"];
    script.expected_results = vec![Some(Content::Text("2".into()))];
    let host =
        TestHost::new(Arc::new(script)).with_execution(Arc::new(TestExecution::default()), false);
    let runtime = LocalToolExecutionRuntime::in_memory(
        LocalExecutionLimits::default(),
        Arc::new(|_, _, _| true),
    )
    .await
    .unwrap();
    let result = agent
        .run("Look up the count")
        .host(execution.attach(host.checkpoint_bindings().0, runtime.clone()))
        .await
        .unwrap();
    assert_eq!(result.into_output().unwrap().count, 2);
    assert!(policy.wrapped.load(Ordering::Relaxed));
    assert!(
        runtime
            .retire(Instant::now() + Duration::from_secs(5))
            .await
    );
}

#[tokio::test]
async fn embedded_memory_tools_keep_working_state_and_accept_handoff() {
    let agent = Agent::builder("working")
        .capability(owlagent::WorkingStateCapability)
        .capability(owlagent::HandoffCapability::default())
        .output_json::<Answer>()
        .build()
        .unwrap();
    let mut script = Script::new(json!({"count": 1, "private": "ok"}));
    script.calls = vec![
        ("note_write", r#"{"key":"topic","value":"rust"}"#),
        ("note_read", r#"{"key":"topic"}"#),
        ("task_list", "{}"),
        ("handoff", r#"{"summary":"Saved the topic"}"#),
    ];
    script.expected_tools = vec![
        "task_create",
        "task_update",
        "task_list",
        "task_delete",
        "note_write",
        "note_read",
        "handoff",
    ];
    script.expected_results = vec![
        Some(Content::Structured {
            role: "owlagent.notes".into(),
            value: json!({"written":"topic"}),
        }),
        Some(Content::Structured {
            role: "owlagent.notes".into(),
            value: json!("rust"),
        }),
        Some(Content::Structured {
            role: "owlagent.tasks".into(),
            value: json!({}),
        }),
        Some(Content::Text(
            "Summary queued for the next settled history boundary.".into(),
        )),
    ];
    let result = agent.run("work").embedded(script.binding()).await.unwrap();
    assert_eq!(result.into_output().unwrap().count, 1);
}

#[tokio::test]
async fn embedded_skills_read_the_configured_revision() {
    use owlagent::{
        RequestContext, RunIdentity, SafeFailure, SkillContent, SkillLimits, SkillMetadata,
        SkillRef, SkillRevision, SkillSource, SkillsCapability,
    };
    struct Source(SkillRef);
    impl SkillSource for Source {
        fn source(&self) -> &'static str {
            "fixture"
        }
        fn catalog<'a>(
            &'a self,
            _: &'a RunIdentity,
            _: SkillLimits,
            _: Instant,
        ) -> BoxFuture<'a, Result<Vec<SkillMetadata>, SafeFailure>> {
            Box::pin(async {
                Ok(vec![SkillMetadata {
                    reference: self.0.clone(),
                    name: "build".into(),
                    description: "Build policy".into(),
                    location: None,
                }])
            })
        }
        fn read<'a>(
            &'a self,
            _: &'a RunIdentity,
            reference: &'a SkillRef,
            _: SkillLimits,
            _: Instant,
        ) -> BoxFuture<'a, Result<SkillContent, SafeFailure>> {
            Box::pin(async move {
                assert_eq!(reference, &self.0);
                Ok(SkillContent {
                    reference: reference.clone(),
                    text: "Run checks".into(),
                })
            })
        }
    }
    let reference = SkillRef {
        source: "fixture".into(),
        id: "build".into(),
        revision: SkillRevision::Revision("v1".into()),
    };
    let agent = Agent::builder("skills")
        .capability(SkillsCapability::default())
        .output_json::<Answer>()
        .build()
        .unwrap();
    let mut script = Script::new(json!({"count":1,"private":"ok"}));
    script.calls = vec![("read_skill", r#"{"name":"build"}"#)];
    script.expected_tools = vec!["read_skill"];
    script.expected_results = vec![Some(Content::Structured {
        role: "owlagent.skill".into(),
        value: json!({"reference":reference,"text":"Run checks"}),
    })];
    let host = EmbeddedHost::new(script.binding()).with_request_context(RequestContext {
        skill_sources: vec![Arc::new(Source(reference))],
        ..Default::default()
    });
    let result = agent.run("build").embedded(host).await.unwrap();
    assert_eq!(result.into_output().unwrap().count, 1);
}
