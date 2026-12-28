use std::{collections::BTreeSet, sync::atomic::AtomicBool};

use owlagent_core::BoxFuture;
use owlagent_core::{CallArguments, HistoryScope, LineageId, ResponsePart, RunId, ThreadId};
use owlagent_harness::{
    capability::{Capability, CapabilityId, CapabilityRequirements},
    checkpoint::RestoreRequest,
    run::{AgentContext, EgressPolicy, ModelBinding, RunBindings, RunIdentity, RunUse},
    tools::{ToolSource, Toolset},
};
use owlagent_model::{CancellationToken, SuspensionRequirements};

use super::*;

fn end_without_value(id: u32) -> Step {
    Step::Emit(ProviderEvent::PartEnd { id, value: None })
}

fn no_args(name: &str) -> Vec<Step> {
    vec![
        call(0, name, false),
        end_without_value(0),
        finish(FinishReason::ToolRequest),
    ]
}

#[tokio::test]
async fn omitted_argument_frames_are_empty_objects_only_at_the_decoding_boundary() {
    let seen = Arc::new(AtomicUsize::new(0));
    let calls = seen.clone();
    let mut hidden = ToolDeclaration::new("hidden", json!({"type":"object"}));
    group(&mut hidden);
    let contract = OutputContract::new(
        OutputSchema::Tools {
            declarations: vec![ToolDefinition::Function {
                name: "answer".into(),
                input_schema: json!({"type":"object"}),
                description: None,
                strict: owlagent_model::Strictness::Auto,
                defer_loading: false,
            }],
            forced_choice: None,
        },
        |candidate| match candidate {
            OutputCandidate::Tool { arguments, .. } if arguments == json!({}) => {
                Ok("accepted".to_owned())
            }
            _ => Err(failure("expected_empty_output")),
        },
        |_| Ok(()),
        |_| None,
    );
    let agent = builder()
        .output(contract)
        .tool(counting_tool(hidden, &seen, true))
        .tool(Tool::raw_standalone(
            ToolDeclaration::new("read", json!({"type":"object"})),
            |value| {
                if value == json!({}) {
                    Ok(value)
                } else {
                    Err(failure("not_empty"))
                }
            },
            None,
            move |_: Value, _| {
                calls.fetch_add(1, Ordering::SeqCst);
                Box::pin(async { Ok(()) })
            },
            |()| Ok(Vec::new()),
        ))
        .tool(Tool::raw_standalone(
            ToolDeclaration::new("required", json!({"type":"object","required":["field"]})),
            |value: Value| {
                value
                    .get("field")
                    .map(|_| value.clone())
                    .ok_or_else(|| failure("missing_field"))
            },
            None,
            |_, _| Box::pin(async { Ok(()) }),
            |()| Ok(Vec::new()),
        ))
        .build()
        .unwrap();
    let invalid = vec![
        call(0, "read", false),
        Step::Emit(ProviderEvent::PartEnd {
            id: 0,
            value: Some(PartValue::Arguments("{".into())),
        }),
        finish(FinishReason::ToolRequest),
    ];
    let model = model([
        no_args("list_tool_groups"),
        no_args("read"),
        no_args("discover_tools"),
        no_args("required"),
        invalid,
        vec![
            call(0, "answer", true),
            end_without_value(0),
            finish(FinishReason::ToolRequest),
        ],
    ]);
    let host = TestHost::new(model).with_execution(Arc::new(TestExecution::default()), false);
    let result = run(&agent, &host).await;
    assert_eq!(result.output.as_deref(), Some("accepted"));
    assert_eq!(seen.load(Ordering::SeqCst), 1);
    assert_eq!(
        disposition(&reply_group(&result, 0)[0]),
        &CallDisposition::Returned
    );
    for index in 2..=4 {
        assert!(matches!(
            &reply_group(&result, index)[0],
            RequestPart::RetryPrompt { call: Some(_), .. }
        ));
    }
    assert_omitted_arguments_preserved(&result);
    assert_valid_cut_and_public_history(&result);
}

fn assert_omitted_arguments_preserved(result: &RunResult<String>) {
    let cut = result.checkpoint.latest_candidate().unwrap();
    let actual: Vec<_> = cut
        .state()
        .history
        .messages
        .iter()
        .filter_map(|m| match m {
            Message::Response(response) => response.parts.first(),
            Message::Request(_) => None,
        })
        .collect();
    assert!(
        actual[..4]
            .iter()
            .all(|part| matches!(part, ResponsePart::ToolCall(call) if call.arguments.is_none()))
    );
    assert!(
        matches!(actual[4], ResponsePart::ToolCall(call) if matches!(call.arguments, Some(CallArguments::InvalidRaw(_))))
    );
    assert!(matches!(actual[5], ResponsePart::OutputCall(call) if call.arguments.is_none()));
}

pub(super) fn assert_valid_cut_and_public_history(result: &RunResult<String>) {
    let cut = result.checkpoint.latest_candidate().unwrap();
    let state = cut.state();
    owlagent_core::validate_history(
        &state.history.scope,
        &state.history,
        &BTreeSet::new(),
        state.history_evidence.as_ref(),
    )
    .unwrap();
    owlagent_core::validate_history(
        &result.public_history.scope,
        &result.public_history,
        &BTreeSet::new(),
        None,
    )
    .unwrap();
}

#[tokio::test]
async fn standalone_and_external_construct_for_a_nonunit_agent() {
    let agent = AgentBuilder::new("nonunit")
        .deps::<String>()
        .unpriced()
        .tool(Tool::raw_standalone(
            ToolDeclaration::new("read", json!({"type":"object"})),
            Ok::<Value, _>,
            None,
            |_, _| Box::pin(async { Ok(()) }),
            |()| Ok(Vec::new()),
        ))
        .tool(Tool::external(
            ToolDeclaration::new("external", json!({"type":"object"})),
            owlagent_harness::tools::ExternalContract::new("fixture", json!({}), Ok, |_, _| {
                Ok(Value::Null)
            }),
            owlagent_harness::tools::ExternalDelivery::Blocking,
        ))
        .tool_override(
            "tool/native/external",
            owlagent_harness::tools::ToolOverride {
                defer: Some(false),
                presentation: None,
            },
        )
        .build()
        .unwrap();
    let host = TestHost::new(model([no_args("read"), no_args("external"), text("done")]))
        .with_execution(Arc::new(TestExecution::default()), false);
    let result = agent
        .run(input())
        .deps("dependencies".to_owned())
        .host(host.bindings().0)
        .await
        .unwrap();
    assert_eq!(result.output.as_deref(), Some("done"));
    assert_eq!(
        disposition(&reply_group(&result, 0)[0]),
        &CallDisposition::Returned
    );
    assert!(
        matches!(disposition(&reply_group(&result, 1)[0]), CallDisposition::Failed(error) if error.code == "deferred_tool_unsupported")
    );
}

#[test]
fn builder_rejects_invalid_static_tool_registrations() {
    let calls = Arc::new(AtomicUsize::new(0));
    for declaration in [
        ToolDeclaration::new("", json!({})),
        ToolDeclaration::new("invalid", json!(false)),
    ] {
        assert!(matches!(
            builder()
                .tool(counting_tool(declaration, &calls, true))
                .build(),
            Err(owlagent_harness::composition::BuildError::InvalidToolRegistration { .. })
        ));
    }
}

#[test]
fn typed_registration_requires_an_object_root_but_accepts_composed_schemas() {
    use owlagent_harness::composition::BuildError;

    #[derive(serde::Deserialize, serde::Serialize, schemars::JsonSchema)]
    #[serde(untagged)]
    enum Composite {
        Object { count: u32 },
        Scalar(u32),
    }

    let result = builder()
        .tool_fn("scalar", "Takes a scalar", |_: u32| async {})
        .build();
    let Err(BuildError::InvalidToolRegistration { name, reason }) = result else {
        panic!("expected the scalar tool registration to fail");
    };
    assert_eq!(name, "scalar");
    assert_eq!(reason.code, "tool_arguments_schema_excludes_object");

    assert!(
        builder()
            .tool_fn(
                "composed",
                "Accepts an object",
                |args: Composite| async move {
                    match args {
                        Composite::Object { count } | Composite::Scalar(count) => count.to_string(),
                    }
                }
            )
            .build()
            .is_ok()
    );
}

#[tokio::test(start_paused = true)]
async fn cancelling_a_low_level_tool_token_does_not_interrupt_its_lease() {
    let agent = builder()
        .tool(Tool::raw_standalone(
            ToolDeclaration::new("read", json!({"type":"object"})),
            Ok::<Value, SafeFailure>,
            None,
            |_, cancel| {
                Box::pin(async move {
                    cancel.cancel();
                    // Stay pending longer than the owner's one-second interruption drain.
                    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                    Ok(())
                })
            },
            |()| Ok(vec![Content::Text("finished".into())]),
        ))
        .build()
        .unwrap();
    let host = TestHost::new(model([no_args("read"), text("done")]))
        .with_execution(Arc::new(TestExecution::default()), false);
    let result = run(&agent, &host).await;
    assert_eq!(result.output.as_deref(), Some("done"));
    assert_eq!(
        disposition(&reply_group(&result, 0)[0]),
        &CallDisposition::Returned
    );
}

#[tokio::test(start_paused = true)]
async fn owner_cancellation_reaches_the_read_only_tool_context() {
    #[derive(serde::Deserialize, serde::Serialize, schemars::JsonSchema)]
    struct Empty {}

    let entered = Arc::new(tokio::sync::Notify::new());
    let observed = Arc::new(AtomicBool::new(false));
    let entered_by_tool = entered.clone();
    let observed_by_tool = observed.clone();
    let agent = builder()
        .tool_with_context(
            "read",
            "Wait for cancellation",
            move |_: Arc<()>, _: Empty, ctx| {
                let entered = entered_by_tool.clone();
                let observed = observed_by_tool.clone();
                async move {
                    assert!(!ctx.is_cancelled());
                    entered.notify_one();
                    ctx.cancelled().await;
                    assert!(ctx.is_cancelled());
                    observed.store(true, Ordering::SeqCst);
                }
            },
        )
        .build()
        .unwrap();
    let host = TestHost::new(model([no_args("read")]))
        .with_execution(Arc::new(TestExecution::default()), false);
    let (bindings, cancel) = host.bindings();
    let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(agent.run(input()).host(bindings), async {
            entered.notified().await;
            cancel.cancel();
        })
    })
    .await
    .unwrap();
    assert!(observed.load(Ordering::SeqCst));
    assert!(matches!(
        result.unwrap().outcome.disposition(),
        RunDisposition::Cancelled
    ));
}

struct ScopedTool {
    owner: CapabilityId,
    declared: bool,
    proxy: bool,
    revoke: Arc<AtomicBool>,
    calls: Arc<AtomicUsize>,
}

impl Capability for ScopedTool {
    fn id(&self) -> &CapabilityId {
        &self.owner
    }

    fn requirements(&self) -> CapabilityRequirements {
        let mut requirements = CapabilityRequirements::default();
        requirements.grants = self.declared.then(|| "read".into()).into_iter().collect();
        requirements
    }

    fn bind(
        self: std::sync::Arc<Self>,
        _: owlagent_harness::run::BindContext<'_>,
    ) -> Result<owlagent_harness::capability::Binding, SafeFailure> {
        Ok(
            owlagent_harness::capability::Binding::shared(Arc::new(AtomicBool::new(false)))
                .with_hooks(self),
        )
    }
}
impl owlagent_harness::capability::BoundCapability for ScopedTool {
    fn on_run_enter<'a>(
        &'a self,
        mut context: AgentContext<'a>,
    ) -> BoxFuture<'a, Result<(), SafeFailure>> {
        context
            .scratch::<Arc<AtomicBool>>()
            .unwrap()
            .store(true, Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    }

    fn toolsets(
        self: std::sync::Arc<Self>,
    ) -> Vec<std::sync::Arc<dyn owlagent_harness::tools::BoundToolset>> {
        vec![self]
    }
}
impl owlagent_harness::tools::BoundToolset for ScopedTool {
    fn id(&self) -> &'static str {
        "ScopedTool"
    }
    fn prepare<'a>(
        &'a self,
        context: owlagent_harness::capability::RunView<'a>,
    ) -> owlagent_harness::capability::HookFuture<'a, owlagent_harness::tools::Toolset> {
        assert!(
            context
                .service::<Arc<AtomicBool>>()
                .unwrap()
                .load(Ordering::SeqCst)
        );
        let mut tool = ToolDeclaration::new("get", json!({"type":"object"}));
        tool.grant = Some("read".into());
        if self.proxy {
            group(&mut tool);
        }
        let revoke = self.revoke.clone();
        let calls = self.calls.clone();
        Box::pin(async move {
            Ok(Toolset::default().raw_standalone(
                tool,
                move |value| {
                    revoke.store(true, Ordering::SeqCst);
                    Ok(value)
                },
                None,
                move |_: Value, _| {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Box::pin(async { Ok(()) })
                },
                |()| Ok(Vec::new()),
            ))
        })
    }
}

#[tokio::test]
async fn owner_tools_use_live_scratch_and_require_a_declared_current_grant() {
    for proxy in [false, true] {
        for declared in [false, true] {
            let revoke = Arc::new(AtomicBool::new(false));
            let calls = Arc::new(AtomicUsize::new(0));
            let cap = ScopedTool {
                owner: CapabilityId::new("scoped"),
                declared,
                proxy,
                revoke: revoke.clone(),
                calls: calls.clone(),
            };
            let turn = if proxy {
                argument_turn(
                    "call_tool",
                    &json!({"group":"files_","name":"get","arguments":{}}),
                )
            } else {
                no_args("get")
            };
            let model = model([turn, text("finished")]);
            let agent = builder().capability_arc(Arc::new(cap)).build().unwrap();
            let thread = ThreadId::new("scoped");
            let execution = Arc::new(TestExecution::default());
            let bindings = RunBindings::new(
                RunIdentity {
                    history: HistoryScope {
                        thread_id: thread.clone(),
                        lineage_id: LineageId::new("tools"),
                    },
                    run_id: RunId::new("scoped"),
                    principal: "host".into(),
                },
                ModelBinding::new(model.clone(), EgressPolicy::LocalOnly),
                Arc::new({
                    let revoke = revoke.clone();
                    move |_, operation| {
                        !matches!(operation, RunUse::Grant { .. }) || !revoke.load(Ordering::SeqCst)
                    }
                }),
                CancellationToken::new(),
            )
            .with_thread_ordering(execution.ordering(&thread))
            .with_effect_gate(execution);
            let result = agent.run(input()).host(bindings).await.unwrap();
            assert_eq!(calls.load(Ordering::SeqCst), 0);
            assert_eq!(revoke.load(Ordering::SeqCst), declared);
            if declared {
                assert_eq!(result.output.as_deref(), Some("finished"));
            } else {
                assert!(
                    matches!(result.outcome.disposition(), RunDisposition::Failed(error) if error.code == "tool_grant_undeclared")
                );
                assert_eq!(model.received().len(), 0);
            }
        }
    }
}

struct ResumeTool {
    owner: CapabilityId,
    source_changed: Arc<AtomicBool>,
    calls: Arc<AtomicUsize>,
    proxy: bool,
}

impl Capability for ResumeTool {
    fn id(&self) -> &CapabilityId {
        &self.owner
    }

    fn bind(
        self: std::sync::Arc<Self>,
        _: owlagent_harness::run::BindContext<'_>,
    ) -> Result<owlagent_harness::capability::Binding, owlagent_core::SafeFailure> {
        Ok(owlagent_harness::capability::Binding::default().with_hooks(self))
    }
}
impl owlagent_harness::capability::BoundCapability for ResumeTool {
    fn toolsets(
        self: std::sync::Arc<Self>,
    ) -> Vec<std::sync::Arc<dyn owlagent_harness::tools::BoundToolset>> {
        vec![self]
    }
}
impl owlagent_harness::tools::BoundToolset for ResumeTool {
    fn id(&self) -> &'static str {
        "ResumeTool"
    }
    fn prepare<'a>(
        &'a self,
        _: owlagent_harness::capability::RunView<'a>,
    ) -> owlagent_harness::capability::HookFuture<'a, owlagent_harness::tools::Toolset> {
        let mut tool = ToolDeclaration::new("get", json!({"type":"object"}));
        let changed = self.source_changed.load(Ordering::SeqCst);
        tool.source = ToolSource::Named(if changed { "replacement" } else { "original" }.into());
        tool.permission = if changed {
            PermissionMode::Allow
        } else {
            PermissionMode::Deny
        };
        if self.proxy {
            group(&mut tool);
        }
        Box::pin(async move { Ok(Toolset::default().tool(counting_tool(tool, &self.calls, true))) })
    }
}

#[tokio::test]
async fn continuation_compares_the_actual_routes_even_when_the_provider_projection_matches() {
    for proxy in [false, true] {
        for changed in [false, true] {
            let source_changed = Arc::new(AtomicBool::new(false));
            let calls = Arc::new(AtomicUsize::new(0));
            let agent = builder()
                .capability_arc(Arc::new(ResumeTool {
                    owner: CapabilityId::new("portable"),
                    source_changed: source_changed.clone(),
                    calls: calls.clone(),
                    proxy,
                }))
                .build()
                .unwrap();
            let (name, arguments) = if proxy {
                (
                    "call_tool",
                    json!({"group":"files_","name":"get","arguments":{}}),
                )
            } else {
                ("get", json!({}))
            };
            let model = model([
                vec![
                    call(0, name, false),
                    Step::Emit(ProviderEvent::Suspended(SuspensionRequirements {
                        predecessor: "prior".into(),
                        continuation: "token".into(),
                    })),
                ],
                vec![close(0, &arguments), finish(FinishReason::ToolRequest)],
                text("after continuation"),
            ]);
            let host = TestHost::new(model.clone())
                .with_execution(Arc::new(TestExecution::default()), false);
            let first = agent
                .run(input())
                .host(host.checkpoint_bindings().0)
                .await
                .unwrap();
            assert_eq!(first.outcome.disposition(), &RunDisposition::Suspended);
            let cut = first.checkpoint.latest_candidate().unwrap();
            let mut request = RestoreRequest::new(cut.clone());
            request.resume_usage = true;
            source_changed.store(changed, Ordering::SeqCst);
            let result = agent
                .resume(request)
                .host(host.successor_bindings(&cut).unwrap().0)
                .await
                .unwrap();
            assert_eq!(calls.load(Ordering::SeqCst), 0);
            if changed {
                assert!(
                    matches!(result.outcome.disposition(), RunDisposition::Failed(error) if error.code == "checkpoint_tool_routes_changed")
                );
                assert_eq!(model.received().len(), 1);
                assert_eq!(host.evidence().admissions.len(), 1);
            } else {
                assert_eq!(result.output.as_deref(), Some("after continuation"));
                assert!(matches!(
                    disposition(&reply_group(&result, 0)[0]),
                    CallDisposition::Denied { .. }
                ));
                assert_eq!(model.received().len(), 3);
                assert_eq!(host.evidence().admissions.len(), 2);
            }
        }
    }
}

use owlagent_harness::tools::{
    EffectEvidence, EffectGate, EffectIntent, EffectPermit, GateDecision,
};
use owlagent_harness::tools::{
    ExecutionControl, ExecutionStatus, LocalExecutionLimits, LocalToolExecutionRuntime,
    ToolExecutionCapability, ToolExecutionRuntime,
};
use std::time::{Duration, Instant};
// The TestExecution gate fences its own runtime leases. This gate serves the local runtime.
struct LocalGate;
impl EffectGate for LocalGate {
    fn before_effect<'a>(
        &'a self,
        intent: &'a EffectIntent,
    ) -> BoxFuture<'a, Result<GateDecision, SafeFailure>> {
        Box::pin(async move {
            Ok(GateDecision::Permit(EffectPermit::issue(
                intent.clone(),
                Instant::now() + Duration::from_secs(5),
                || true,
            )))
        })
    }
    fn record<'a>(
        &'a self,
        _: &'a EffectIntent,
        _: EffectEvidence,
    ) -> BoxFuture<'a, Result<(), SafeFailure>> {
        Box::pin(async { Ok(()) })
    }
    fn reconcile<'a>(
        &'a self,
        _: &'a RunIdentity,
        _: &'a EffectIntent,
    ) -> BoxFuture<'a, Result<EffectEvidence, SafeFailure>> {
        Box::pin(async { Err(failure("unexpected_reconciliation")) })
    }
}

#[tokio::test]
async fn typed_background_tool_retains_object_metadata_and_omits_binary_data() {
    let release = Arc::new(tokio::sync::Notify::new());
    let tool = export_tool(&release);
    let capability = Arc::new(ToolExecutionCapability::default());
    let agent = builder()
        .output_text()
        .capability_arc(capability.clone())
        .tool(tool)
        .build()
        .unwrap();
    let runtime = LocalToolExecutionRuntime::in_memory(
        LocalExecutionLimits::default(),
        Arc::new(|_, _, _| true),
    )
    .await
    .unwrap();
    let gate = Arc::new(TestExecution::default());
    let host = TestHost::new(model([no_args("export"), text("released")]))
        .with_execution(gate.clone(), false);
    let bindings = capability.attach(
        host.checkpoint_bindings()
            .0
            .with_effect_gate(Arc::new(LocalGate)),
        runtime.clone(),
    );
    let caller = bindings.identity().clone();
    let result = tokio::time::timeout(Duration::from_secs(5), agent.run(input()).host(bindings))
        .await
        .unwrap()
        .unwrap();
    let replies = reply_group(&result, 0);
    let CallDisposition::Retained { execution_id } = disposition(&replies[0]) else {
        panic!("expected a receipt: {replies:?}")
    };
    release.notify_one();
    let control = ExecutionControl {
        caller,
        execution: execution_id.clone(),
    };
    assert_eq!(
        runtime
            .wait(&control, Instant::now() + Duration::from_secs(5))
            .await
            .unwrap(),
        ExecutionStatus::Succeeded
    );
    let host = TestHost::new(model([
        argument_turn("tool_execution_result", &json!({"execution": execution_id})),
        text("read"),
    ]))
    .with_execution(gate, false);
    let result = agent
        .run(input())
        .host(capability.attach(
            host.thread_bindings(&control.caller.history).0,
            runtime.clone(),
        ))
        .await
        .unwrap();
    let replies = reply_group(&result, 0);
    let RequestPart::ToolReturn(reply) = &replies[0] else {
        panic!("control result")
    };
    let [Content::Structured { value, .. }] = reply.content.as_slice() else {
        panic!("{reply:?}")
    };
    assert_eq!(
        value["content"][0],
        json!({"object_ref":{"catalog_id":"files","object_id":"report"},"display_name":"report.png","media_type":"image/png"})
    );
    assert!(value["content"][1]["omitted"].is_string());
    assert!(!value.to_string().contains("private"));
    assert!(
        runtime
            .retire(Instant::now() + Duration::from_secs(5))
            .await
    );
}

#[test]
fn inconsistent_transfer_declarations_are_rejected_at_registration() {
    for transferable in [true, false] {
        let mut declaration = ToolDeclaration::new("inconsistent", json!({"type":"object"}));
        declaration.transferable = transferable;
        declaration.release_after = (!transferable).then_some(std::time::Duration::ZERO);
        assert!(
            builder()
                .tool(counting_tool(declaration, &Arc::default(), true))
                .build()
                .is_err()
        );
    }
}

fn export_tool(release: &Arc<tokio::sync::Notify>) -> Tool<()> {
    let wait = release.clone();
    Tool::no_args("export", "Export an object", move || {
        let wait = wait.clone();
        async move {
            wait.notified().await;
            vec![
                Content::Object {
                    reference: owlagent_core::ObjectRef {
                        catalog_id: "files".into(),
                        object_id: "report".into(),
                    },
                    media_type: Some("image/png".into()),
                    display_name: Some("report.png".into()),
                },
                Content::Image {
                    media_type: "image/png".into(),
                    source: owlagent_core::MediaSource::Url(
                        "https://example.invalid/private".into(),
                    ),
                    detail: None,
                },
            ]
        }
    })
    .with_release_after(Duration::ZERO)
}
