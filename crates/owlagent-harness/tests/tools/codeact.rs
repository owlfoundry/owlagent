use std::{
    collections::BTreeMap,
    sync::{Mutex, atomic::AtomicBool},
    time::Duration,
};

use owlagent_core::BoxFuture;
use owlagent_harness::{
    capability::{
        Binding, BoundCapability, Capability, CapabilityId, HookFuture, RunView,
        codeact::{
            CodeActCallbacks, CodeActCapability, CodeActFault, CodeActLimits, CodeActRequest,
            CodeActRunner, CodeActRuntime, CodeActSession, CodeActToolPolicy,
        },
    },
    environment::{
        EnvironmentBinding, EnvironmentMount, EnvironmentSource, MountCatalog,
        direct_local::LocalEnvironmentSource,
    },
    run::BindContext,
    tools::{DeferWhen, EffectOwner, Inventory, OrderingPolicy, ToolsetLayer},
};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

use super::*;

#[derive(Default)]
pub(super) struct Runtime {
    opened: AtomicUsize,
    closed: Arc<AtomicUsize>,
    did_close: Arc<Notify>,
    late: Arc<Mutex<Option<CodeActCallbacks>>>,
    reached: Arc<Notify>,
    release: Arc<Notify>,
}

struct Session {
    closed: Arc<AtomicUsize>,
    did_close: Arc<Notify>,
    late: Arc<Mutex<Option<CodeActCallbacks>>>,
    reached: Arc<Notify>,
    release: Arc<Notify>,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum Instruction {
    Call {
        name: String,
        #[serde(default)]
        args: Option<Value>,
        #[serde(default)]
        denied: bool,
    },
    AssertCall {
        name: String,
        args: Value,
        pointer: String,
        expected: Value,
    },
    CallPair {
        first: String,
        second: String,
    },
    Store {
        key: String,
        value: Value,
    },
    Load {
        key: String,
    },
    Catalog,
    Print {
        text: String,
    },
    Submit {
        value: String,
        #[serde(default)]
        denied: bool,
    },
    Burst {
        name: String,
        exhaust: bool,
    },
    Wait,
    Inputs,
    Fail,
    Panic,
}

impl CodeActRuntime for Runtime {
    fn supports(&self, _: CodeActLimits) -> bool {
        true
    }

    fn open(&self, _: CodeActLimits) -> Result<Arc<dyn CodeActSession>, CodeActFault> {
        self.opened.fetch_add(1, Ordering::SeqCst);
        Ok(Arc::new(Session {
            closed: self.closed.clone(),
            did_close: self.did_close.clone(),
            late: self.late.clone(),
            reached: self.reached.clone(),
            release: self.release.clone(),
        }))
    }
}

impl CodeActSession for Session {
    fn evaluate(&self, request: CodeActRequest) -> BoxFuture<'static, Result<Value, CodeActFault>> {
        let reached = self.reached.clone();
        let release = self.release.clone();
        *self.late.lock().unwrap() = Some(request.callbacks.clone());
        Box::pin(async move {
            let instructions: Vec<Instruction> =
                serde_json::from_str(&request.source).map_err(|_| CodeActFault::Script)?;
            let mut value = Value::Null;
            for instruction in instructions {
                match instruction {
                    Instruction::Call { name, args, denied } => {
                        let outcome = request
                            .callbacks
                            .call(name, args.unwrap_or_else(|| json!({})))
                            .await;
                        assert_eq!(outcome.is_err(), denied);
                    }
                    Instruction::AssertCall {
                        name,
                        args,
                        pointer,
                        expected,
                    } => {
                        let result = request.callbacks.call(name, args).await.unwrap();
                        assert_eq!(result.pointer(&pointer), Some(&expected));
                    }
                    Instruction::CallPair { first, second } => {
                        let (a, b) = tokio::join!(
                            async {
                                let result = request.callbacks.call(first, json!({})).await;
                                reached.notify_one();
                                result
                            },
                            request.callbacks.call(second, json!({})),
                        );
                        a.map_err(|_| CodeActFault::Script)?;
                        b.map_err(|_| CodeActFault::Script)?;
                    }
                    Instruction::Store { key, value } => request
                        .callbacks
                        .store(&key, value)
                        .map_err(|_| CodeActFault::Script)?,
                    Instruction::Load { key } => {
                        value = request
                            .callbacks
                            .load(&key)
                            .map_err(|_| CodeActFault::Script)?
                            .unwrap_or_default();
                    }
                    Instruction::Submit { value, denied } => {
                        assert_eq!(
                            request
                                .callbacks
                                .submit("answer".into(), json!({"answer":value}))
                                .is_err(),
                            denied
                        );
                    }
                    Instruction::Burst { name, exhaust } => {
                        let calls = futures_util::future::join_all(
                            (0..8).map(|_| request.callbacks.call(name.clone(), json!({}))),
                        );
                        tokio::select! {
                            results = calls => assert!(results.iter().all(Result::is_err)),
                            () = release.notified(), if exhaust => return Err(CodeActFault::MemoryLimit),
                        }
                    }
                    Instruction::Print { text } => {
                        assert!(request.callbacks.print(&text).is_err());
                    }
                    Instruction::Catalog => {
                        value = request
                            .callbacks
                            .catalog()
                            .map_err(|_| CodeActFault::Script)?;
                    }
                    Instruction::Wait => {
                        reached.notify_one();
                        release.notified().await;
                    }
                    Instruction::Inputs => value = request.inputs.clone(),
                    Instruction::Fail => return Err(CodeActFault::Script),
                    Instruction::Panic => panic!("test runtime panic"),
                }
            }
            Ok(value)
        })
    }

    fn close(&self) -> BoxFuture<'static, ()> {
        self.closed.fetch_add(1, Ordering::SeqCst);
        self.did_close.notify_one();
        Box::pin(std::future::ready(()))
    }
}

fn inline(instructions: &Value) -> Value {
    json!({"code":instructions.to_string()})
}

fn eligible(name: &str) -> ToolDeclaration {
    let mut d = ToolDeclaration::new(name, json!({"type":"object"}));
    d.codeact = CodeActToolPolicy::Inline;
    d
}

fn local_mount(directory: &tempfile::TempDir) -> EnvironmentMount {
    let root = directory.path().to_str().unwrap();
    let source = Arc::new(LocalEnvironmentSource::new(root, root, None).unwrap());
    let descriptor = source.descriptor();
    EnvironmentMount {
        alias: "work".into(),
        working_directory: None,
        ceiling: descriptor.actions,
        binding: EnvironmentBinding {
            target: descriptor.target,
            configuration_revision: "initial".into(),
            authority_revision: "grant".into(),
            authority: Arc::new(|_| true),
        },
        source,
    }
}

#[derive(Deserialize, Serialize)]
struct ObjectArgument {
    value: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    external: bool,
}

fn approved_object_tool(calls: Arc<AtomicUsize>) -> Tool<()> {
    let mut tool = eligible("save_object");
    tool.permission = PermissionMode::Ask;
    tool.supports_object_refs = true;
    Tool::raw_standalone(
        tool,
        |value| {
            serde_json::from_value::<ObjectArgument>(value).map_err(|_| failure("expected_uri"))
        },
        Some(|argument: &mut ObjectArgument, visit| visit(&mut argument.value)),
        move |argument, _| {
            assert_eq!(argument.value, "YWJjZGVmZ2hpamtsbW5v");
            calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        },
        |()| Ok(Vec::new()),
    )
}

struct Layer(CapabilityId, [Arc<dyn ToolsetLayer>; 1]);
impl Capability for Layer {
    fn id(&self) -> &CapabilityId {
        &self.0
    }
    fn bind(self: Arc<Self>, _: BindContext<'_>) -> Result<Binding, SafeFailure> {
        Ok(Binding::default().with_hooks(self))
    }
}
impl BoundCapability for Layer {
    fn tool_layers(&self) -> &[Arc<dyn ToolsetLayer>] {
        &self.1
    }
}

#[tokio::test]
async fn layer_cannot_group_a_codeact_runner() {
    struct GroupRunner(&'static str);
    impl ToolsetLayer for GroupRunner {
        fn apply<'a>(&'a self, _: RunView<'a>, inventory: &'a mut Inventory) -> HookFuture<'a, ()> {
            Box::pin(async move {
                let handle = inventory
                    .iter()
                    .find(|(_, _, tool)| tool.name == self.0)
                    .unwrap()
                    .0;
                inventory.set_group(
                    handle,
                    Some(ToolGroup {
                        name: "proxy_".into(),
                        description: "Proxy".into(),
                    }),
                )
            })
        }
    }
    for runner in ["run_code", "run_program"] {
        let root = tempfile::tempdir().unwrap();
        let runtime = Arc::new(Runtime::default());
        let provider = model([text("unexpected")]);
        let host = TestHost::new(provider.clone())
            .with_execution(Arc::new(TestExecution::default()), false);
        let agent = builder()
            .output_text()
            .capability(CodeActCapability::new([
                CodeActRunner::Inline,
                CodeActRunner::Program,
            ]))
            .capability(Layer(
                CapabilityId::new("group"),
                [Arc::new(GroupRunner(runner))],
            ))
            .build()
            .unwrap();
        let (bindings, _environment) = host
            .bindings()
            .0
            .with_codeact_runtime(runtime.clone())
            .bind_mounts(MountCatalog::new([local_mount(&root)], Some("work")).unwrap());
        let result = agent.run(input()).host(bindings).await.unwrap();
        assert!(
            matches!(result.outcome.disposition(), RunDisposition::Failed(error) if error.code == "grouped_codeact_runner"),
            "{runner}: {:?}",
            result.outcome.disposition()
        );
        assert_eq!(provider.received().len(), 0);
        assert_eq!(runtime.opened.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn runner_low_risk_review_cannot_clear_layer_approval() {
    use owlagent_harness::tools::{ReviewRequest, Risk, ToolPermissions, ToolReviewer};
    struct RequireApproval;
    impl ToolsetLayer for RequireApproval {
        fn apply<'a>(&'a self, _: RunView<'a>, inventory: &'a mut Inventory) -> HookFuture<'a, ()> {
            Box::pin(async move {
                let handle = inventory
                    .iter()
                    .find(|(_, _, d)| d.name == "run_code")
                    .unwrap()
                    .0;
                inventory.require_approval(handle)
            })
        }
    }
    struct Low(Arc<AtomicUsize>);
    impl ToolReviewer for Low {
        fn revision(&self) -> &'static str {
            "low"
        }
        fn review<'a>(&'a self, _: &'a ReviewRequest) -> HookFuture<'a, Risk> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(Risk::Low) })
        }
    }
    for grant in [None, Some(false), Some(true)] {
        let runtime = Arc::new(Runtime::default());
        let reviewed = Arc::new(AtomicUsize::new(0));
        let approvals = Arc::new(AtomicUsize::new(0));
        let provider = model([argument_turn("run_code", &inline(&json!([]))), text("done")]);
        let host =
            TestHost::new(provider).with_execution(Arc::new(TestExecution::default()), false);
        let agent = builder()
            .output_text()
            .tool_permissions(ToolPermissions {
                default: PermissionMode::Review,
                ..Default::default()
            })
            .capability(CodeActCapability::new([CodeActRunner::Inline]))
            .capability(Layer(
                CapabilityId::new("approval"),
                [Arc::new(RequireApproval)],
            ))
            .build()
            .unwrap();
        let mut bindings = host
            .bindings()
            .0
            .with_codeact_runtime(runtime.clone())
            .with_tool_reviewer(Arc::new(Low(reviewed.clone())));
        if let Some(approve) = grant {
            let count = approvals.clone();
            bindings = bindings.with_codeact_approval(Arc::new(move |_| {
                count.fetch_add(1, Ordering::SeqCst);
                Box::pin(async move { approve })
            }));
        }
        let result = agent.run(input()).host(bindings).await.unwrap();
        assert_eq!(result.output.as_deref(), Some("done"));
        assert_eq!(reviewed.load(Ordering::SeqCst), 1);
        assert_eq!(
            approvals.load(Ordering::SeqCst),
            usize::from(grant.is_some())
        );
        assert_eq!(
            runtime.opened.load(Ordering::SeqCst),
            usize::from(grant == Some(true))
        );
    }
}

#[tokio::test]
async fn directory_callbacks_require_parent_tool_budget() {
    for name in ["list_tools", "describe_tool", "discover_tools"] {
        let mut member = eligible("member");
        member.presentation.group = Some(ToolGroup {
            name: "ops".into(),
            description: "Operations".into(),
        });
        let instructions = inline(&json!([{"op":"call", "name":name,"denied":true}]));
        let host = TestHost::new(model([
            argument_turn("run_code", &instructions),
            text("done"),
        ]))
        .with_execution(Arc::new(TestExecution::default()), false);
        let agent = builder()
            .output_text()
            .capability(CodeActCapability::new([CodeActRunner::Inline]))
            .tool(counting_tool(member, &Arc::default(), true))
            .build()
            .unwrap();
        let mut overrides = RunOverrides::default();
        overrides.limits.budget.tool_calls = Some(1);
        let result = agent
            .run(input())
            .overrides(overrides)
            .host(
                host.bindings()
                    .0
                    .with_codeact_runtime(Arc::new(Runtime::default())),
            )
            .await
            .unwrap();
        assert!(
            matches!(result.outcome.disposition(), RunDisposition::Failed(e) if e.code == "tool_call_limit"),
            "{name}: {:?}",
            result.outcome.disposition()
        );
    }
}

#[tokio::test]
async fn codeact_tool_directory_redacts_referenced_literal_defaults() {
    let mut member = eligible("member");
    member.presentation.group = Some(ToolGroup {
        name: "ops".into(),
        description: "Operations".into(),
    });
    member.schema = json!({"type":"object", "properties":{"apiKey":{"$ref":"urn:fixture:payload"}},
        "$defs":{"Value":{"$id":"urn:fixture:payload","allOf":[{"$ref":"urn:fixture:leaf"}],"type":"string","default":"private-default"}},
        "definitions":{"Leaf":{"$id":"urn:fixture:leaf","const":"private-constant"}}});
    let instructions = inline(&json!([
        {"op":"assert_call","name":"describe_tool","args":{"group":"ops","name":"member"},
         "pointer":"/schema/$defs/Value/default","expected":"[REDACTED]"},
        {"op":"assert_call","name":"describe_tool","args":{"group":"ops","name":"member","pointer":"/schema/$defs/Value/default"},
         "pointer":"","expected":"[REDACTED]"},
        {"op":"assert_call","name":"describe_tool","args":{"group":"ops","name":"member","pointer":"/schema/definitions/Leaf/const"},
         "pointer":"","expected":"[REDACTED]"}
    ]));
    let host = TestHost::new(model([
        argument_turn("run_code", &instructions),
        text("done"),
    ]))
    .with_execution(Arc::new(TestExecution::default()), false);
    let agent = builder()
        .output_text()
        .capability_arc(Arc::new(CodeActCapability::new([CodeActRunner::Inline])))
        .tool(counting_tool(member, &Arc::new(AtomicUsize::new(0)), true))
        .build()
        .unwrap();
    let runtime = Arc::new(Runtime::default());
    let result = agent
        .run(input())
        .host(host.bindings().0.with_codeact_runtime(runtime.clone()))
        .await
        .unwrap();
    assert_eq!(result.output.as_deref(), Some("done"));
    assert_eq!(runtime.opened.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn codeact_dispatches_direct_and_proxy_as_distinct_children_without_extra_replies() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut member = eligible("member");
    member.presentation.group = Some(ToolGroup {
        name: "ops".into(),
        description: "Operations".into(),
    });
    let (reads, export, uri) = super::objects::counted_export("tool/native/save_object").await;
    let object_calls = Arc::new(AtomicUsize::new(0));
    let reader = Arc::new(reads);
    let decision_count = Arc::new(AtomicUsize::new(0));
    let approvals = decision_count.clone();
    let execution = Arc::new(TestExecution::default());
    let instructions = inline(&json!([
        {"op":"call","name":"write"},
        {"op":"call","name":"call_tool","args":{"group":"ops","name":"member","arguments":{}}},
        {"op":"call","name":"call_tool","args":{"group":"ops","name":"member","arguments":{}}},
        {"op":"call","name":"run_code","denied":true},
        {"op":"call","name":"member","denied":true},
        {"op":"call","name":"excluded","denied":true},
        {"op":"call","name":"deferred","denied":true},
        {"op":"call","name":"save_object","args":{"value":uri},"denied":true},
        {"op":"call","name":"save_object","args":{"value":uri}}
    ]));
    let host = TestHost::new(model([
        argument_turn("run_code", &instructions),
        text("finished"),
    ]))
    .with_execution(execution.clone(), false);
    let agent = builder()
        .output_text()
        .capability_arc(Arc::new(CodeActCapability::new([CodeActRunner::Inline])))
        .capability(owlagent_harness::capability::builtin::ToolDiscoveryCapability::default())
        .tool(counting_tool(eligible("write"), &calls, true))
        .tool(counting_tool(member, &calls, true))
        .tool(approved_object_tool(object_calls.clone()))
        .tool(counting_tool(eligible("deferred"), &calls, true).defer_when(|_| DeferWhen::Ask))
        .tool(counting_tool(
            ToolDeclaration::new("excluded", json!({"type":"object"})),
            &calls,
            true,
        ))
        .build()
        .unwrap();
    let runtime = Arc::new(Runtime::default());
    let bindings = host
        .bindings()
        .0
        .with_codeact_runtime(runtime.clone())
        .with_tool_object_export(export)
        .with_codeact_approval(Arc::new({
            let reader = reader.clone();
            move |request| {
                let reader = reader.clone();
                let approvals = approvals.clone();
                Box::pin(async move {
                    if !request.target.surface.ends_with("/save_object") {
                        return false;
                    }
                    assert_eq!(reader(), 0, "object bytes may not be read before approval");
                    approvals.fetch_add(1, Ordering::SeqCst) != 0
                })
            }
        }));
    let scope = bindings.identity().history.clone();
    let result = agent.run(input()).host(bindings).await.unwrap();
    assert_eq!(
        calls.load(Ordering::SeqCst),
        3,
        "{:?}",
        result.outcome.disposition()
    );
    assert_discovered_targets(&result);
    let entries = execution.ordering(&scope.thread_id).snapshot().entries;
    assert_eq!(entries.len(), 5);
    assert_eq!(decision_count.load(Ordering::SeqCst), 2);
    assert_eq!(object_calls.load(Ordering::SeqCst), 1);
    assert_eq!(reader(), 1);
    let parent = &entries[0];
    let mut ids = std::collections::BTreeSet::new();
    for child in &entries[1..] {
        assert_eq!(child.parent, Some(parent.position));
        assert!(ids.insert(&child.operations[0].operation));
        let EffectOwner::Tool {
            occurrence,
            execution: None,
        } = &child.admission.owner
        else {
            panic!("foreground child")
        };
        assert!(occurrence.path.len() >= 2);
    }
    assert_eq!(reply_group(&result, 0).len(), 1);
    assert_eq!(runtime.closed.load(Ordering::SeqCst), 1);
}

#[cfg(feature = "otel")]
#[tokio::test]
async fn inline_approvals_are_recorded_once_on_the_runner_and_callback_spans() {
    use opentelemetry::KeyValue;
    use owlagent_harness::tools::ToolPermissions;

    for configured in [false, true] {
        let (_provider, spans, config) = super::trace_fixture();
        let mut config = config();
        for name in ["run_code", "inspect"] {
            config
                .capture
                .tools
                .insert(format!("tool/native/{name}"), vec![]);
        }
        let runtime = Arc::new(Runtime::default());
        let args = inline(&json!([{"op":"call","name":"inspect","denied":true}]));
        let host = TestHost::new(model([argument_turn("run_code", &args), text("done")]))
            .with_execution(Arc::new(TestExecution::default()), false);
        let agent = builder()
            .otel(config)
            .output_text()
            .tool_permissions(ToolPermissions {
                default: PermissionMode::Ask,
                ..Default::default()
            })
            .capability_arc(Arc::new(CodeActCapability::new([CodeActRunner::Inline])))
            .tool(counting_tool(
                eligible("inspect"),
                &Arc::new(AtomicUsize::new(0)),
                true,
            ))
            .build()
            .unwrap();
        let bindings = host.bindings().0.with_codeact_runtime(runtime.clone());
        let bindings = if configured {
            bindings.with_codeact_approval(Arc::new(|request| {
                Box::pin(async move { request.target.surface.ends_with("/run_code") })
            }))
        } else {
            bindings
        };
        let result = agent.run(input()).host(bindings).await.unwrap();
        assert_eq!(result.output.as_deref(), Some("done"));
        assert_eq!(
            runtime.opened.load(Ordering::SeqCst),
            usize::from(configured)
        );
        let spans = spans.get_finished_spans().unwrap();
        let observed: Vec<_> = spans
            .iter()
            .flat_map(|span| {
                span.events
                    .iter()
                    .filter(|event| event.name == "owlagent.approval.decision")
                    .map(move |event| (span, event))
            })
            .collect();
        assert_eq!(observed.len(), 2 * usize::from(configured));
        if configured {
            for (name, decision) in [("run_code", "approve"), ("inspect", "deny")] {
                let events: Vec<_> = observed
                    .iter()
                    .filter(|(span, _)| {
                        span.name == "execute_tool"
                            && span.attributes.contains(&KeyValue::new(
                                "gen_ai.tool.name",
                                format!("tool/native/{name}"),
                            ))
                    })
                    .map(|(_, event)| event)
                    .collect();
                assert_eq!(events.len(), 1, "{name}");
                assert_eq!(events[0].attributes, [KeyValue::new("decision", decision)]);
            }
        }
    }
}

fn counted_output(checked: Arc<AtomicUsize>) -> OutputContract<String> {
    OutputContract::new(
        output_schema(),
        |candidate| match candidate {
            OutputCandidate::Tool { arguments, .. } => {
                Ok(arguments["answer"].as_str().unwrap().to_owned())
            }
            _ => unreachable!(),
        },
        move |_| {
            checked.fetch_add(1, Ordering::SeqCst);
            Ok(())
        },
        |_| None,
    )
}

fn five_byte_results() -> CodeActLimits {
    CodeActLimits {
        result_bytes: 5,
        ..Default::default()
    }
}

#[tokio::test]
async fn first_codeact_output_uses_the_existing_validator_and_single_function_reply() {
    for catch_failure in [true, false] {
        let validations = Arc::new(AtomicUsize::new(0));
        let mut instructions = Vec::new();
        if catch_failure {
            instructions.push(json!({"op":"call","name":"fail_target","denied":true}));
        }
        instructions.extend([
            json!({"op":"submit","value":"first"}),
            json!({"op":"submit","value":"second","denied":true}),
        ]);
        let mut args = inline(&json!(instructions));
        args["allow_final_output"] = Value::Bool(true);
        let host = TestHost::new(model([argument_turn("run_code", &args)]))
            .with_execution(Arc::new(TestExecution::default()), false);
        let mut agent = builder().output(counted_output(validations.clone()));
        if catch_failure {
            agent = agent.tool(Tool::raw_standalone(
                eligible("fail_target"),
                Ok,
                None,
                |_: Value, _| Box::pin(async { Err(failure("target_failed")) }),
                |()| Ok(Vec::new()),
            ));
        }
        let capability = CodeActCapability::new([CodeActRunner::Inline]);
        let capability = if catch_failure {
            capability
        } else {
            capability.with_limits(five_byte_results())
        };
        let result = agent
            .capability_arc(Arc::new(capability))
            .build()
            .unwrap()
            .run(input())
            .host(
                host.bindings()
                    .0
                    .with_codeact_runtime(Arc::new(Runtime::default())),
            )
            .await
            .unwrap();
        assert_eq!(
            result.output.as_deref(),
            Some("first"),
            "{:?}",
            result.outcome.disposition()
        );
        assert_eq!(validations.load(Ordering::SeqCst), 1);
        assert_eq!(reply_group(&result, 0).len(), 1);
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "observe the retained runner and its state across compaction and successor admission"
)]
async fn retained_inline_claim_survives_a_receipt_and_fences_late_state_writes() {
    let runtime = Arc::new(Runtime::default());
    let mut restart = inline(&json!([]));
    restart["restart"] = Value::Bool(true);
    let first =
        inline(&json!([{"op":"store","key":"saved","value":7}, {"op":"wait"}, {"op":"fail"}]));
    let execution = Arc::new(TestExecution::default());
    let host = TestHost::new(model([
        argument_turn("run_code", &first),
        argument_turn("run_code", &restart),
        text("finished"),
        vec![finish(FinishReason::ContextExhausted)],
        argument_turn("run_code", &inline(&json!([{"op":"load","key":"saved"}]))),
        text("restored"),
    ]))
    .with_execution(execution.clone(), true);
    let agent = builder()
        .output_text()
        .capability_arc(Arc::new(
            CodeActCapability::new([CodeActRunner::Inline])
                .with_release_after(Duration::from_millis(100)),
        ))
        .build()
        .unwrap();
    let bindings = host
        .checkpoint_bindings()
        .0
        .with_codeact_runtime(runtime.clone());
    let ordering = execution.ordering(&bindings.identity().history.thread_id);
    let result = agent.run(input()).host(bindings).await.unwrap();
    assert!(matches!(
        disposition(&reply_group(&result, 0)[0]),
        CallDisposition::Retained { .. }
    ));
    assert!(
        matches!(disposition(&reply_group(&result, 1)[0]), CallDisposition::Failed(error) if error.code == "codeact_busy")
    );
    assert_eq!(runtime.opened.load(Ordering::SeqCst), 1);
    let state = result
        .outcome
        .state()
        .get(&CapabilityId::new("owlagent.codeact"))
        .unwrap();
    let owlagent_core::BytesValue::Inline(payload) = &state.payload else {
        panic!("inline state")
    };
    assert_eq!(
        serde_json::from_slice::<Value>(payload).unwrap(),
        json!({"saved":7})
    );
    assert_eq!(ordering.catalog_dependencies().len(), 1);
    let late = runtime.late.lock().unwrap().clone().unwrap();
    assert!(late.store("late", json!(true)).is_err());
    let use_cut = |cut: Arc<owlagent_harness::checkpoint::CheckpointCandidate>, key| {
        let mut restore = owlagent_harness::checkpoint::RestoreRequest::new(cut.clone());
        let mut next = input();
        next.key.input_id = InputId::new(key);
        restore.input = Some(next);
        let bindings = host
            .successor_bindings(&cut)
            .unwrap()
            .0
            .with_codeact_runtime(runtime.clone());
        (restore, bindings)
    };
    let (restore, successor) = use_cut(
        result.checkpoint.latest_candidate().unwrap(),
        "while-retained",
    );
    let blocked = agent
        .resume(restore)
        .host(
            successor.with_compaction(owlagent_harness::run::CompactionBinding {
                summary_timeout: Some(Duration::from_secs(2)),
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    assert!(
        matches!(blocked.outcome.disposition(), RunDisposition::Failed(error) if error.code == "context_compaction_runner_busy"),
        "{:?}",
        blocked.outcome.disposition()
    );
    runtime.release.notify_one();
    tokio::time::timeout(Duration::from_secs(1), async {
        while runtime.closed.load(Ordering::SeqCst) == 0
            || !ordering.catalog_dependencies().is_empty()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let (restore, successor) = use_cut(
        blocked.checkpoint.latest_candidate().unwrap(),
        "after-drain",
    );
    let resumed = agent.resume(restore).host(successor).await.unwrap();
    let replies = reply_group(&resumed, 2);
    assert!(
        matches!(&replies[..], [RequestPart::ToolReturn(reply)] if matches!(&reply.content[..], [Content::Structured {value, .. }] if value == &json!(7)))
    );
}

#[tokio::test]
async fn programs_use_bound_file_bytes_and_reject_oversize_source_before_creating_a_session() {
    let root = tempfile::tempdir().unwrap();
    let replacement = tempfile::tempdir().unwrap();
    std::fs::write(replacement.path().join("valid"), "[]").unwrap();
    std::fs::write(
        root.path().join("valid"),
        r#"[{"op":"wait"},{"op":"inputs"}]"#,
    )
    .unwrap();
    std::fs::write(replacement.path().join("large"), " ".repeat(300)).unwrap();
    let runtime = Arc::new(Runtime::default());
    let args = json!({"path":"valid","alias":"work","inputs":{"value":1}});
    let invalid = json!({"path":"large","alias":"work"});
    let host = TestHost::new(model([
        vec![
            call(0, "run_program", false),
            close(0, &args),
            call(1, "run_program", false),
            close(1, &args),
            finish(FinishReason::ToolRequest),
        ],
        argument_turn("run_program", &args),
        argument_turn("run_program", &invalid),
        text("finished"),
    ]))
    .with_execution(Arc::new(TestExecution::default()), false);
    let agent = builder()
        .output_text()
        .capability_arc(Arc::new(
            CodeActCapability::new([CodeActRunner::Program]).with_limits(CodeActLimits {
                source_bytes: 256,
                ..Default::default()
            }),
        ))
        .build()
        .unwrap();
    let (bindings, environment) = host
        .bindings()
        .0
        .with_codeact_runtime(runtime.clone())
        .bind_mounts(MountCatalog::new([local_mount(&root)], Some("work")).unwrap());
    let replace = Arc::new(AtomicBool::new(false));
    let next = Mutex::new(Some(local_mount(&replacement)));
    let bindings = TestHost::authorize_bindings(
        bindings,
        Arc::new({
            let replace = replace.clone();
            move |_, action| {
                use owlagent_harness::run::RunUse;
                if matches!(
                    action,
                    RunUse::Effect {
                        method: "environment.file.read",
                        ..
                    }
                ) && replace.swap(false, Ordering::SeqCst)
                {
                    environment
                        .replace(next.lock().unwrap().take().unwrap())
                        .unwrap();
                }
                true
            }
        }),
    );
    let running = tokio::spawn(agent.run(input()).host(bindings).stream().collect());
    tokio::time::timeout(Duration::from_secs(2), async {
        while runtime.opened.load(Ordering::SeqCst) < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    // Both executions are waiting in their own session. Replacing the named file cannot
    // replace the source already authorized, read and bound to either one.
    std::fs::write(root.path().join("valid"), r#"[{"op":"fail"}]"#).unwrap();
    replace.store(true, Ordering::SeqCst);
    runtime.release.notify_waiters();
    let result = tokio::time::timeout(Duration::from_secs(2), running)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let replies = reply_group(&result, 0);
    assert_eq!(replies.len(), 2);
    for reply in &replies {
        let RequestPart::ToolReturn(reply) = reply else {
            panic!("program reply")
        };
        assert_eq!(reply.disposition, CallDisposition::Returned);
        assert!(
            matches!(&reply.content[..], [Content::Structured { value, .. }] if value == &json!({"value":1}))
        );
    }
    assert!(!replace.load(Ordering::SeqCst));
    // Replacement during the read-authority callback happens after pin. The third
    // invocation therefore reads the original lease's failing program, not the replacement.
    for (index, code) in [(1, "codeact_script_failed"), (2, "environment_limit")] {
        assert!(
            matches!(disposition(&reply_group(&result, index)[0]), CallDisposition::Failed(error) if error.code == code)
        );
    }
    assert_eq!(runtime.opened.load(Ordering::SeqCst), 3);
    assert_eq!(runtime.closed.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn foreground_children_pass_a_later_barrier_but_unknown_evidence_stops_the_runner() {
    use owlagent_core::EffectDisposition;
    use owlagent_harness::{
        checkpoint::BoundaryKind,
        testing::{CutFault, GateFault},
        tools::OrderingPolicy,
    };

    for lost in [false, true] {
        let calls = Arc::new(AtomicUsize::new(0));
        let barrier_calls = Arc::new(AtomicUsize::new(0));
        let execution = Arc::new(TestExecution::default());
        let runtime = Arc::new(Runtime::default());
        let instructions = inline(&json!([
            {"op":"wait"}, {"op":"call","name":"target","denied":lost}
        ]));
        let host = TestHost::new(model([
            argument_turn("run_code", &instructions),
            text("finished"),
        ]))
        .with_execution(execution.clone(), false);
        let agent = builder()
            .output_text()
            .capability_arc(Arc::new(CodeActCapability::new([CodeActRunner::Inline])))
            .tool(counting_tool(eligible("target"), &calls, true))
            .build()
            .unwrap();
        let bindings = host
            .checkpoint_bindings()
            .0
            .with_codeact_runtime(runtime.clone());
        if lost {
            // Keep the child's BeforeEffect as the last durable cut, simulating a crash
            // before the completed/interrupted history was published.
            for boundary in [BoundaryKind::Interrupted, BoundaryKind::Terminal] {
                host.checkpoints().fault_next(boundary, CutFault::Reject);
            }
        }
        let scope = bindings.identity().history.clone();
        let ordering = execution.ordering(&scope.thread_id);
        let running = tokio::spawn(agent.clone().run(input()).host(bindings).stream().collect());
        runtime.reached.notified().await;
        let mut declaration = ToolDeclaration::new("fence", json!({"type":"object"}));
        declaration.ordering = OrderingPolicy::Barrier;
        let barrier_host = TestHost::new(model([
            argument_turn("fence", &json!({})),
            text("finished"),
        ]))
        .with_execution(execution.clone(), false);
        let barrier_agent = builder()
            .output_text()
            .tool(counting_tool(declaration, &barrier_calls, true))
            .build()
            .unwrap();
        let (barrier_bindings, cancel) = barrier_host.thread_bindings(&scope);
        let barrier = tokio::spawn(
            barrier_agent
                .run(input())
                .host(barrier_bindings)
                .stream()
                .collect(),
        );
        tokio::time::timeout(Duration::from_secs(2), async {
            while ordering.snapshot().entries.len() < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(barrier_calls.load(Ordering::SeqCst), 0);
        assert_eq!(ordering.snapshot().entries[1].predecessors, [1]);
        if lost {
            execution.fault_gate(GateFault::LoseAcknowledgement);
        }
        runtime.release.notify_one();
        let result = tokio::time::timeout(Duration::from_secs(2), running)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let ledger = ordering.snapshot();
        assert_eq!(ledger.entries[2].parent, Some(1));
        assert_eq!(ledger.entries[2].predecessors, [] as [u64; 0]);
        assert_eq!(calls.load(Ordering::SeqCst), usize::from(!lost));
        if lost {
            cancel.cancel();
            assert_eq!(
                ledger.entries[2].operations[0].disposition,
                Some(EffectDisposition::UnknownEffect)
            );
            assert!(matches!(
                result.outcome.disposition(),
                RunDisposition::Failed(_)
            ));
            assert_unknown_child_is_not_replayed(&host, &agent, runtime).await;
            assert_eq!(calls.load(Ordering::SeqCst), 0);
        }
        tokio::time::timeout(Duration::from_secs(2), barrier)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(barrier_calls.load(Ordering::SeqCst), usize::from(!lost));
    }
}

async fn assert_unknown_child_is_not_replayed(
    host: &TestHost,
    agent: &Agent<(), String>,
    runtime: Arc<Runtime>,
) {
    use owlagent_harness::checkpoint::{BoundaryKind, Frontier, RestoreRequest};
    let cut = host.checkpoints().retained().into_iter().find(|cut| {
        cut.kind() == BoundaryKind::BeforeEffect && matches!(&cut.state().frontier, Frontier::BeforeEffect { effect } if effect.method == "target")
    }).unwrap();
    let bindings = host
        .successor_bindings(&cut)
        .unwrap()
        .0
        .with_codeact_runtime(runtime);
    let restored = agent
        .resume(RestoreRequest::new(cut))
        .host(bindings)
        .await
        .unwrap();
    assert!(matches!(
        disposition(&reply_group(&restored, 0)[0]),
        CallDisposition::Interrupted {
            effect: owlagent_core::EffectDisposition::UnknownEffect,
            ..
        }
    ));
}

#[tokio::test(start_paused = true)]
async fn timeout_and_memory_limit_cancel_and_join_eight_outstanding_callbacks() {
    for exhaust in [false, true] {
        let reached = Arc::new(Notify::new());
        let active = Arc::new(AtomicUsize::new(0));
        let handler = {
            let active = active.clone();
            let reached = reached.clone();
            move |_: Value, cancellation: owlagent_model::CancellationToken| {
                let active = active.clone();
                let reached = reached.clone();
                Box::pin(async move {
                    if active.fetch_add(1, Ordering::SeqCst) == 7 {
                        reached.notify_one();
                    }
                    cancellation.cancelled().await;
                    active.fetch_sub(1, Ordering::SeqCst);
                    Err(failure("cancelled_callback"))
                }) as BoxFuture<'static, Result<(), SafeFailure>>
            }
        };
        let tool = Tool::raw_standalone(eligible("block"), Ok, None, handler, |()| Ok(Vec::new()));
        let agent = builder()
            .output_text()
            .tool(tool)
            .capability_arc(Arc::new(
                CodeActCapability::new([CodeActRunner::Inline]).with_limits(CodeActLimits {
                    wall_time: Duration::from_secs(5),
                    ..Default::default()
                }),
            ))
            .build()
            .unwrap();
        let instructions = inline(&json!([{"op":"burst","name":"block","exhaust":exhaust}]));
        let runtime = Arc::new(Runtime::default());
        let execution = Arc::new(TestExecution::default());
        let host = TestHost::new(model([
            argument_turn("run_code", &instructions),
            text("finished"),
        ]))
        .with_execution(execution.clone(), false);
        let running = tokio::spawn(
            agent
                .run(input())
                .host(host.bindings().0.with_codeact_runtime(runtime.clone())),
        );
        reached.notified().await;
        assert_eq!(active.load(Ordering::SeqCst), 8);
        if exhaust {
            runtime.release.notify_one();
        } else {
            tokio::time::advance(Duration::from_secs(5)).await;
        }
        let result = tokio::time::timeout(Duration::from_secs(3), running)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(
            matches!(disposition(&reply_group(&result, 0)[0]), CallDisposition::Failed(error) if error.code == if exhaust { "codeact_memory_limit" } else { "run_deadline_elapsed" })
        );
        assert_eq!(active.load(Ordering::SeqCst), 0);
        assert_eq!(runtime.closed.load(Ordering::SeqCst), 1);
        assert_eq!(
            result.execution_obligations,
            [] as [owlagent_harness::tools::ExecutionObligation; 0]
        );
    }
}

#[tokio::test]
async fn callback_at_its_reply_ceiling_is_charged_to_cumulative_traffic() {
    let payload = vec![Content::Text("x".repeat(256))];
    let result_bytes = serde_json::to_vec(&payload).unwrap().len();
    let argument_bytes = serde_json::to_vec(&("data", json!({}))).unwrap().len();
    let calls = Arc::new(AtomicUsize::new(0));
    let dispatched = calls.clone();
    let tool = Tool::raw_standalone(
        eligible("data"),
        Ok,
        None,
        move |_: Value, _| {
            dispatched.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        },
        move |()| Ok(payload.clone()),
    );
    let agent = builder()
        .output_text()
        .tool(tool)
        .capability_arc(Arc::new(
            CodeActCapability::new([CodeActRunner::Inline]).with_limits(CodeActLimits {
                result_bytes,
                traffic_bytes: 2 * (argument_bytes + result_bytes) - 1,
                ..Default::default()
            }),
        ))
        .build()
        .unwrap();
    let args = inline(&json!([
        {"op":"call","name":"data"},
        {"op":"call","name":"data","denied":true}
    ]));
    let host = TestHost::new(model([argument_turn("run_code", &args), text("finished")]))
        .with_execution(Arc::new(TestExecution::default()), false);
    let result = agent
        .run(input())
        .host(
            host.bindings()
                .0
                .with_codeact_runtime(Arc::new(Runtime::default())),
        )
        .await
        .unwrap();
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "exhaustion occurred after the second dispatch"
    );
    assert!(
        matches!(disposition(&reply_group(&result, 0)[0]), CallDisposition::Failed(error) if error.code == "codeact_limit")
    );
}

#[tokio::test]
async fn a_runtime_panic_closes_the_owned_session_and_leaves_unknown_evidence() {
    let args = inline(&json!([{"op":"panic"}]));
    let execution = Arc::new(TestExecution::default());
    let host = TestHost::new(model([argument_turn("run_code", &args), text("finished")]))
        .with_execution(execution.clone(), false);
    let runtime = Arc::new(Runtime::default());
    let bindings = host.bindings().0.with_codeact_runtime(runtime.clone());
    let ordering = execution.ordering(&bindings.identity().history.thread_id);
    let agent = builder()
        .output_text()
        .capability_arc(Arc::new(CodeActCapability::new([CodeActRunner::Inline])))
        .build()
        .unwrap();
    agent.run(input()).host(bindings).await.unwrap();
    assert_eq!(runtime.closed.load(Ordering::SeqCst), 1);
    assert_eq!(
        ordering.snapshot().entries[0].operations[0].disposition,
        Some(owlagent_core::EffectDisposition::UnknownEffect)
    );
}

#[tokio::test]
async fn inline_approval_never_replaces_an_external_obligation() {
    use super::deferred::{fresh, overrides, result_contract};
    use owlagent_harness::tools::{ReviewAction, ReviewPolicy};

    for (permission, requested_external, effective_external) in [
        (PermissionMode::Ask, true, false),
        (PermissionMode::Ask, false, true),
        (PermissionMode::Review, true, false),
        (PermissionMode::Allow, false, true),
    ] {
        let (reads, export, uri) = super::objects::counted_export("tool/native/save_object").await;
        let calls = Arc::new(AtomicUsize::new(0));
        let dispatched = calls.clone();
        let mut declaration = eligible("save_object");
        declaration.permission = permission;
        declaration.supports_object_refs = true;
        let tool = Tool::raw_standalone(
            declaration,
            move |value| {
                let mut argument = serde_json::from_value::<ObjectArgument>(value).unwrap();
                argument.external = effective_external;
                Ok(argument)
            },
            Some(|argument: &mut ObjectArgument, visit| visit(&mut argument.value)),
            move |_, _| {
                dispatched.fetch_add(1, Ordering::SeqCst);
                Box::pin(async { Ok(()) })
            },
            |()| Ok(Vec::new()),
        )
        .defer_when(|value| {
            if value["external"] == true {
                DeferWhen::External(result_contract())
            } else {
                DeferWhen::Ask
            }
        });
        let mut static_deferred = eligible("wait_for_host");
        static_deferred.defer = true;
        let agent = builder()
            .output_text()
            .tool(tool)
            .tool(counting_tool(static_deferred, &calls, true))
            .tool_review_policy(ReviewPolicy {
                on_failure: ReviewAction::Ask,
                ..Default::default()
            })
            .capability_arc(Arc::new(CodeActCapability::new([CodeActRunner::Inline])))
            .build()
            .unwrap();
        let args = inline(&json!([
            {"op":"call","name":"save_object","args":{"value":uri,"external":requested_external},"denied":true},
            {"op":"call","name":"wait_for_host","denied":true},
            {"op":"catalog"}
        ]));
        let host = TestHost::new(model([argument_turn("run_code", &args), text("done")]))
            .with_execution(Arc::new(TestExecution::default()), false);
        let result = agent
            .run(input())
            .overrides(overrides())
            .host(
                fresh(&host)
                    .with_tool_object_export(export)
                    .with_codeact_runtime(Arc::new(Runtime::default()))
                    .with_codeact_approval(Arc::new(|_| Box::pin(async { true }))),
            )
            .await
            .unwrap();
        assert_eq!(result.output.as_deref(), Some("done"));
        assert_eq!(reads(), 0);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        let group = reply_group(&result, 0);
        let RequestPart::ToolReturn(part) = &group[0] else {
            panic!("runner reply")
        };
        let [Content::Structured { value, .. }] = &part.content[..] else {
            panic!("catalog reply: {part:?}")
        };
        assert!(value["direct"].get("save_object").is_some());
        assert!(value["direct"].get("wait_for_host").is_none());
    }
}

#[tokio::test]
async fn caught_nested_driver_and_required_failures_still_stop_the_run() {
    use owlagent_harness::tools::ModelToolReviewer;

    for review in [false, true] {
        let validations = Arc::new(AtomicUsize::new(0));
        let validated = validations.clone();
        let mut target = eligible("failing");
        target.required = !review;
        if review {
            target.permission = PermissionMode::Review;
        }
        let agent = builder()
            .output(OutputContract::new(
                output_schema(),
                |_| Ok("incorrectly submitted".to_owned()),
                move |_| {
                    validated.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                },
                |_| None,
            ))
            .tool(Tool::raw_standalone(
                target,
                Ok,
                None,
                |_: Value, _| Box::pin(async { Err(failure("required_target_failed")) }),
                |()| Ok(Vec::new()),
            ))
            .capability_arc(Arc::new(CodeActCapability::new([CodeActRunner::Inline])))
            .build()
            .unwrap();
        let mut args = inline(&json!([
            {"op":"call","name":"failing","denied":true},
            {"op":"submit","value":"not accepted"}
        ]));
        args["allow_final_output"] = Value::Bool(true);
        let model = model([argument_turn("run_code", &args)]);
        let host =
            TestHost::new(model.clone()).with_execution(Arc::new(TestExecution::default()), false);
        let mut bindings = host
            .bindings()
            .0
            .with_codeact_runtime(Arc::new(Runtime::default()));
        if review {
            bindings = bindings
                .with_model_reviewer(ModelToolReviewer::default())
                .with_generation_admission(Arc::new(super::review::BlockReview(host)));
        }
        let result = agent.run(input()).host(bindings).await.unwrap();
        let expected = if review {
            "model_call_check_failed"
        } else {
            "required_target_failed"
        };
        assert!(
            matches!(result.outcome.disposition(), RunDisposition::Failed(error) if error.code == expected),
            "{:?}",
            result.outcome.disposition()
        );
        assert_eq!(validations.load(Ordering::SeqCst), 0);
        assert_eq!(model.received().len(), 1);
        assert_eq!(reply_group(&result, 0).len(), 1);
    }
}

#[tokio::test]
async fn submitted_output_survives_a_sibling_wait_and_validates_once_on_restore() {
    use super::deferred::{approving, fresh, head, overrides, request, successor};
    use owlagent_harness::checkpoint::CheckpointCandidate;

    let validations = Arc::new(AtomicUsize::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let mut waiting = ToolDeclaration::new("wait_for_host", json!({"type":"object"}));
    waiting.permission = PermissionMode::Ask;
    waiting.version = "fixture".into();
    let mut args = inline(&json!([{"op":"submit","value":"checkpoint answer"}]));
    args["allow_final_output"] = Value::Bool(true);
    let host = TestHost::new(model([vec![
        call(0, "run_code", false),
        close(0, &args),
        call(1, "wait_for_host", false),
        close(1, &json!({})),
        finish(FinishReason::ToolRequest),
    ]]))
    .with_execution(Arc::new(TestExecution::default()), false);
    let runtime = Arc::new(Runtime::default());
    let agent = builder()
        .output(counted_output(validations.clone()))
        .tool(counting_tool(waiting, &calls, true))
        .capability_arc(Arc::new(CodeActCapability::new([CodeActRunner::Inline])))
        .build()
        .unwrap();
    let issued = agent
        .run(input())
        .overrides(overrides())
        .host(fresh(&host).with_codeact_runtime(runtime.clone()))
        .await
        .unwrap();
    assert_eq!(issued.outcome.disposition(), &RunDisposition::Suspended);
    assert_eq!(validations.load(Ordering::SeqCst), 0);
    assert_eq!(runtime.opened.load(Ordering::SeqCst), 1);
    let bytes = serde_json::to_vec(head(&host, &issued).as_ref()).unwrap();
    let cut = Arc::new(serde_json::from_slice::<CheckpointCandidate>(&bytes).unwrap());
    let restored = agent
        .resume(request(&cut, |_| approving()))
        .overrides(overrides())
        .host(successor(&host, &cut).with_codeact_runtime(runtime.clone()))
        .await
        .unwrap();
    assert_eq!(restored.output.as_deref(), Some("checkpoint answer"));
    assert_eq!(validations.load(Ordering::SeqCst), 1);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(runtime.opened.load(Ordering::SeqCst), 1);
    assert_eq!(reply_group(&restored, 0).len(), 2);
}

#[tokio::test]
async fn oversized_callback_errors_and_results_seal_the_invocation() {
    for (instructions, limits) in [
        (
            json!([{"op":"submit","value":"not allowed","denied":true}]),
            five_byte_results(),
        ),
        (
            json!([{"op":"store","key":"x","value":1},{"op":"store","key":"y","value":2}]),
            CodeActLimits {
                state_entries: 1,
                ..five_byte_results()
            },
        ),
        (
            json!([{"op":"store","key":"x","value":"large"},{"op":"load","key":"x"}]),
            five_byte_results(),
        ),
        (
            json!([{"op":"call","name":"absent","denied":true}]),
            five_byte_results(),
        ),
        (
            json!([{"op":"burst","name":"target","exhaust":false}]),
            CodeActLimits {
                concurrency: 1,
                ..five_byte_results()
            },
        ),
        (
            json!([{"op":"print","text":"oversized print argument"}]),
            CodeActLimits {
                argument_bytes: 12,
                output_bytes: 12,
                ..Default::default()
            },
        ),
    ] {
        let calls = Arc::new(AtomicUsize::new(0));
        let agent = builder()
            .output_text()
            .tool(counting_tool(eligible("target"), &calls, true))
            .capability_arc(Arc::new(
                CodeActCapability::new([CodeActRunner::Inline]).with_limits(limits),
            ))
            .build()
            .unwrap();
        let host = TestHost::new(model([
            argument_turn("run_code", &inline(&instructions)),
            text("done"),
        ]))
        .with_execution(Arc::new(TestExecution::default()), false);
        let result = agent
            .run(input())
            .host(
                host.bindings()
                    .0
                    .with_codeact_runtime(Arc::new(Runtime::default())),
            )
            .await
            .unwrap();
        assert!(
            matches!(disposition(&reply_group(&result, 0)[0]), CallDisposition::Failed(error) if error.code == "codeact_limit"),
            "{instructions}: {:?}",
            result.outcome.disposition()
        );
    }
}

struct ProgramReadiness {
    source: Arc<dyn EnvironmentSource>,
    entered: Arc<Notify>,
    release: Option<Arc<Notify>>,
}

impl ProgramReadiness {
    fn mount(
        directory: &tempfile::TempDir,
        entered: Arc<Notify>,
        release: Option<Arc<Notify>>,
    ) -> EnvironmentMount {
        let mut mount = local_mount(directory);
        mount.source = Arc::new(Self {
            source: mount.source,
            entered,
            release,
        });
        mount
    }
}

impl EnvironmentSource for ProgramReadiness {
    fn descriptor(&self) -> owlagent_harness::environment::EnvironmentDescriptor {
        self.source.descriptor()
    }

    fn validate_state(
        &self,
        binding: &EnvironmentBinding,
        state: Option<&owlagent_harness::checkpoint::PortableState>,
    ) -> Result<(), owlagent_harness::environment::EnvironmentError> {
        self.source.validate_state(binding, state)
    }

    fn ensure_ready(
        &self,
        state: Option<owlagent_harness::checkpoint::PortableState>,
        cancellation: owlagent_model::CancellationToken,
    ) -> BoxFuture<
        '_,
        Result<
            Box<dyn owlagent_harness::environment::EnvironmentConnector>,
            owlagent_harness::environment::EnvironmentError,
        >,
    > {
        self.entered.notify_one();
        Box::pin(async move {
            let release = async {
                if let Some(release) = &self.release {
                    release.notified().await;
                } else {
                    std::future::pending::<()>().await;
                }
            };
            tokio::select! {
                () = cancellation.cancelled() => Err(owlagent_harness::environment::EnvironmentError::Cancelled),
                () = release => self.source.ensure_ready(state, cancellation).await,
            }
        })
    }
}

#[tokio::test(start_paused = true)]
async fn outer_review_approval_and_readiness_never_starve_an_earlier_runner() {
    use owlagent_harness::tools::{ModelToolReviewer, ToolPermissions};
    use owlagent_model::testing::StepBarrier;

    for mode in [
        PermissionMode::Allow,
        PermissionMode::Ask,
        PermissionMode::Review,
    ] {
        let runtime = Arc::new(Runtime::default());
        let preparing = Arc::new(Notify::new());
        let called = Arc::new(Notify::new());
        let dispatched = called.clone();
        let agent = builder()
            .output_text()
            .tool_permissions(ToolPermissions {
                rules: [("tool/native/run_program".into(), mode)].into(),
                ..Default::default()
            })
            .tool(Tool::raw_standalone(
                eligible("child"),
                Ok,
                None,
                move |_: Value, _| {
                    dispatched.notify_one();
                    Box::pin(async { Ok(()) })
                },
                |()| Ok(Vec::new()),
            ))
            .capability_arc(Arc::new(
                CodeActCapability::new([CodeActRunner::Inline, CodeActRunner::Program])
                    .with_limits(CodeActLimits {
                        wall_time: Duration::from_secs(2),
                        ..Default::default()
                    }),
            ))
            .build()
            .unwrap();
        let mut turns = vec![vec![
            call(0, "run_code", false),
            close(
                0,
                &inline(&json!([{"op":"wait"},{"op":"call","name":"child"}])),
            ),
            call(1, "run_program", false),
            close(1, &json!({"path":"script","alias":"work"})),
            finish(FinishReason::ToolRequest),
        ]];
        let (mut review, pause) = StepBarrier::pair();
        if mode == PermissionMode::Review {
            turns.push(vec![Step::Pause(pause)]);
        }
        turns.push(text("done"));
        let host =
            TestHost::new(model(turns)).with_execution(Arc::new(TestExecution::default()), false);
        let directory = tempfile::tempdir().unwrap();
        let mount = ProgramReadiness::mount(&directory, preparing.clone(), None);
        let (bindings, _) = host
            .bindings()
            .0
            .bind_mounts(MountCatalog::new([mount], Some("work")).unwrap());
        let bindings = bindings
            .with_model_reviewer(ModelToolReviewer::default())
            .with_codeact_runtime(runtime.clone())
            .with_codeact_approval(Arc::new({
                let preparing = preparing.clone();
                move |_| {
                    preparing.notify_one();
                    Box::pin(std::future::pending())
                }
            }));
        let (result, ()) = tokio::time::timeout(Duration::from_secs(3), async {
            tokio::join!(agent.run(input()).host(bindings), async {
                runtime.reached.notified().await;
                if mode != PermissionMode::Review {
                    preparing.notified().await;
                }
                runtime.release.notify_one();
                tokio::time::timeout(Duration::from_secs(1), called.notified())
                    .await
                    .unwrap();
                if mode == PermissionMode::Review {
                    review.arrived().await.unwrap();
                }
            },)
        })
        .await
        .unwrap();
        let result = result.unwrap();
        assert_eq!(result.output.as_deref(), Some("done"));
        let group = reply_group(&result, 0);
        assert_eq!(disposition(&group[0]), &CallDisposition::Returned);
        assert!(
            matches!(disposition(&group[1]), CallDisposition::Failed(error) if error.code == "run_deadline_elapsed")
        );
        assert_eq!(runtime.opened.load(Ordering::SeqCst), 1);
    }
}

#[test]
fn effect_diagnostics_omit_private_operands_and_callback_results() {
    use owlagent_core::{
        CallKey, CallReply, EffectDisposition, OccurrenceId, OperationId, ResponseId,
        TargetOccurrence, TerminalEffectOutcome, ToolReturnPart,
    };
    use owlagent_harness::{
        checkpoint::EffectFrontier,
        tools::{EffectEvidence, EffectIntent, EffectTarget},
    };

    let sentinel = "PRIVATE_CODEACT_d2a71fdb9e";
    let target = EffectTarget {
        surface: "tool/native/test".into(),
        provider: None,
        device: None,
        generation: None,
        session: None,
    };
    let call = CallKey {
        response_id: ResponseId::new("response"),
        ordinal: 0,
    };
    let payload = Arc::new(json!({"payload":sentinel}));
    let frontier = Arc::new(EffectFrontier {
        owner: EffectOwner::Tool {
            occurrence: TargetOccurrence {
                call: call.clone(),
                path: vec![OccurrenceId::new("direct")],
            },
            execution: None,
        },
        target,
        method: "test".into(),
        operands: payload.clone(),
        proposal: payload.clone(),
        decision: payload,
        operation: OperationId::new("operation"),
    });
    let host = TestHost::new(model([]));
    let intent = EffectIntent {
        run: host.bindings().0.identity().clone(),
        effect: frontier.clone(),
    };
    let evidence = EffectEvidence {
        disposition: EffectDisposition::Terminal {
            outcome: TerminalEffectOutcome::Succeeded,
        },
        reply: Some(Arc::new(CallReply::Return(ToolReturnPart {
            call,
            disposition: CallDisposition::Returned,
            content: vec![
                Content::Text(sentinel.into()),
                Content::Structured {
                    role: "codeact".into(),
                    value: json!(sentinel),
                },
            ],
            annotations: BTreeMap::new(),
        }))),
    };
    assert!(
        serde_json::to_vec(frontier.as_ref())
            .unwrap()
            .windows(sentinel.len())
            .any(|value| value == sentinel.as_bytes())
    );
    for diagnostic in [
        format!("{frontier:?}"),
        format!("{intent:?}"),
        format!("{evidence:?}"),
    ] {
        assert!(!diagnostic.contains(sentinel));
        assert!(diagnostic.contains("response"));
    }
}

#[tokio::test(start_paused = true)]
async fn nested_admission_at_the_scope_deadline_does_not_fail_the_run() {
    use owlagent_harness::{checkpoint::BoundaryKind, testing::CutFault};

    let calls = Arc::new(AtomicUsize::new(0));
    let runtime = Arc::new(Runtime::default());
    let agent = builder()
        .output_text()
        .tool(counting_tool(eligible("nested"), &calls, true))
        .capability_arc(Arc::new(
            CodeActCapability::new([CodeActRunner::Inline]).with_limits(CodeActLimits {
                wall_time: Duration::from_secs(2),
                ..Default::default()
            }),
        ))
        .build()
        .unwrap();
    let args = inline(&json!([{"op":"wait"},{"op":"call","name":"nested","denied":true}]));
    let host = TestHost::new(model([argument_turn("run_code", &args), text("done")]))
        .with_execution(Arc::new(TestExecution::default()), false);
    let (result, ()) = tokio::time::timeout(Duration::from_secs(4), async {
        tokio::join!(
            agent.run(input()).host(
                host.checkpoint_bindings()
                    .0
                    .with_codeact_runtime(runtime.clone())
            ),
            async {
                runtime.reached.notified().await;
                host.checkpoints()
                    .fault_next(BoundaryKind::BeforeEffect, CutFault::Pause);
                runtime.release.notify_one();
                host.checkpoints().wait_for_pause().await;
                tokio::time::advance(Duration::from_secs(2)).await;
                host.checkpoints().resume_publish();
            }
        )
    })
    .await
    .unwrap();
    let result = result.unwrap();
    assert_eq!(
        result.output.as_deref(),
        Some("done"),
        "{:?}",
        result.outcome.disposition()
    );
    assert!(
        matches!(disposition(&reply_group(&result, 0)[0]), CallDisposition::Failed(error) if error.code == "run_deadline_elapsed")
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_deferred_batch_preserves_submitted_output_at_an_intermediate_effect_cut() {
    use super::deferred::{
        approving, exact_intent, fresh, original_reply, overrides, record_original, request,
        roundtrip, successor,
    };
    use owlagent_harness::testing::GateFault;

    let validations = Arc::new(AtomicUsize::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let mut waiting = ToolDeclaration::new("wait_for_host", json!({"type":"object"}));
    waiting.permission = PermissionMode::Ask;
    waiting.version = "fixture".into();
    let agent = builder()
        .output(counted_output(validations.clone()))
        .tool(counting_tool(waiting, &calls, true))
        .capability_arc(Arc::new(CodeActCapability::new([
            CodeActRunner::Inline,
            CodeActRunner::Program,
        ])))
        .build()
        .unwrap();
    let mut args = inline(&json!([{"op":"submit","value":"effect-cut answer"}]));
    args["allow_final_output"] = Value::Bool(true);
    let execution = Arc::new(TestExecution::default());
    let host = TestHost::new(model([vec![
        call(0, "run_code", false),
        close(0, &args),
        call(1, "wait_for_host", false),
        close(1, &json!({})),
        call(2, "run_program", false),
        close(2, &json!({"path":"program"})),
        finish(FinishReason::ToolRequest),
    ]]))
    .with_execution(execution.clone(), false);
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(directory.path().join("program"), "[]").unwrap();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let mount = ProgramReadiness::mount(&directory, entered.clone(), Some(release.clone()));
    let (bindings, _) = fresh(&host).bind_mounts(MountCatalog::new([mount], Some("work")).unwrap());
    let runtime = Arc::new(Runtime::default());
    let coordinate = async {
        entered.notified().await;
        runtime.did_close.notified().await;
        execution.fault_gate(GateFault::Pause);
        release.notify_one();
        execution.wait_for_gate().await;
        let cut = roundtrip(host.checkpoints().retained().last().unwrap());
        let intent = exact_intent(&cut);
        assert_eq!(intent.effect.method, "run_program");
        assert_eq!(validations.load(Ordering::SeqCst), 0);
        record_original(
            &execution,
            &intent,
            original_reply(&intent, CallDisposition::Returned),
        )
        .await;
        let (bindings, _) = successor(&host, &cut)
            .bind_mounts(MountCatalog::new([local_mount(&directory)], Some("work")).unwrap());
        let restored = agent
            .resume(request(&cut, |_| approving()))
            .overrides(overrides())
            .host(bindings.with_codeact_runtime(runtime.clone()))
            .await
            .unwrap();
        assert_eq!(
            restored.output.as_deref(),
            Some("effect-cut answer"),
            "{:?}",
            restored.outcome.disposition()
        );
        assert_eq!(validations.load(Ordering::SeqCst), 1);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(runtime.opened.load(Ordering::SeqCst), 1);
        assert_eq!(reply_group(&restored, 0).len(), 3);
    };
    let issuing = Box::pin(
        agent
            .run(input())
            .overrides(overrides())
            .host(bindings.with_codeact_runtime(runtime.clone())),
    );
    tokio::time::timeout(Duration::from_secs(3), async {
        tokio::select! {
            issued = issuing => panic!("issuer finished early: {:?}", issued.unwrap().outcome.disposition()),
            () = Box::pin(coordinate) => (),
        }
    }).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn reviewed_inline_restart_is_busy_before_waiting_for_the_active_feed() {
    use owlagent_harness::tools::{ModelToolReviewer, ToolPermissions};

    let runtime = Arc::new(Runtime::default());
    let release = runtime.release.clone();
    let mut restart = inline(&json!([]));
    restart["restart"] = Value::Bool(true);
    let model = model([
        vec![
            call(0, "run_code", false),
            close(0, &inline(&json!([{"op":"wait"}]))),
            call(1, "run_code", false),
            close(1, &restart),
            call(2, "release", false),
            close(2, &json!({})),
            finish(FinishReason::ToolRequest),
        ],
        text(r#"{"risk":"low","reason":"approved fixture"}"#),
        text("done"),
    ]);
    let host =
        TestHost::new(model.clone()).with_execution(Arc::new(TestExecution::default()), false);
    let agent = builder()
        .tool_permissions(ToolPermissions {
            rules: [("tool/native/run_code".into(), PermissionMode::Review)].into(),
            ..Default::default()
        })
        .capability_arc(Arc::new(CodeActCapability::new([CodeActRunner::Inline])))
        .tool(Tool::raw_standalone(
            ToolDeclaration::new("release", json!({"type":"object"})),
            Ok,
            None,
            move |_: Value, _| {
                release.notify_one();
                Box::pin(async { Ok(()) })
            },
            |()| Ok(Vec::new()),
        ))
        .build()
        .unwrap();
    let bindings = host
        .bindings()
        .0
        .with_model_reviewer(ModelToolReviewer::default())
        .with_codeact_runtime(runtime.clone());
    // Only the third call releases the first feed. The competing restart must settle
    // before that release, without entering a second reviewer or opening a session.
    let result = tokio::time::timeout(
        Duration::from_secs(1),
        Box::pin(agent.run(input()).host(bindings)),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(result.output.as_deref(), Some("done"));
    let group = reply_group(&result, 0);
    assert_eq!(disposition(&group[0]), &CallDisposition::Returned);
    assert!(
        matches!(disposition(&group[1]), CallDisposition::Failed(error) if error.code == "codeact_busy")
    );
    assert_eq!(disposition(&group[2]), &CallDisposition::Returned);
    assert_eq!(model.received().len(), 3);
    assert_eq!(runtime.opened.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn nested_approval_pumps_a_previous_independent_callback_to_its_reply() {
    let runtime = Arc::new(Runtime::default());
    let approved = Arc::new(AtomicUsize::new(0));
    let dispatched = Arc::new(AtomicUsize::new(0));
    let mut first = eligible("first");
    first.ordering = OrderingPolicy::Independent;
    first.transferable = true;
    first.release_after = Some(Duration::ZERO);
    let mut second = eligible("second");
    second.ordering = OrderingPolicy::Independent;
    second.permission = PermissionMode::Ask;
    let release = runtime.release.clone();
    let agent = builder()
        .capability_arc(Arc::new(CodeActCapability::new([CodeActRunner::Inline])))
        .tool(Tool::raw_standalone(
            first,
            Ok,
            None,
            move |_: Value, _| {
                let release = release.clone();
                Box::pin(async move {
                    release.notified().await;
                    Ok(())
                })
            },
            |()| Ok(Vec::new()),
        ))
        .tool(counting_tool(second, &dispatched, true))
        .build()
        .unwrap();
    let execution = Arc::new(TestExecution::default());
    let args = inline(&json!([{"op":"call_pair","first":"first","second":"second"}]));
    let host = TestHost::new(model([argument_turn("run_code", &args), text("done")]))
        .with_execution(execution.clone(), true);
    let bindings = host
        .bindings()
        .0
        .with_codeact_runtime(runtime.clone())
        .with_codeact_approval(Arc::new({
            let approved = approved.clone();
            move |_| {
                let release = runtime.release.clone();
                let reached = runtime.reached.clone();
                let approved = approved.clone();
                Box::pin(async move {
                    // A cannot finish until B enters approval; B cannot receive approval
                    // until A's completed reply traverses the pump back to the runtime.
                    release.notify_one();
                    reached.notified().await;
                    approved.fetch_add(1, Ordering::SeqCst);
                    true
                })
            }
        }));
    let thread = bindings.identity().history.thread_id.clone();
    let result = tokio::time::timeout(
        Duration::from_secs(1),
        Box::pin(agent.run(input()).host(bindings)),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(result.output.as_deref(), Some("done"));
    assert_eq!(approved.load(Ordering::SeqCst), 1);
    assert_eq!(dispatched.load(Ordering::SeqCst), 1);
    assert_eq!(
        disposition(&reply_group(&result, 0)[0]),
        &CallDisposition::Returned
    );
    let entries = execution.ordering(&thread).snapshot().entries;
    assert_eq!(entries.len(), 3);
    for child in &entries[1..] {
        assert_eq!(child.parent, Some(entries[0].position));
        assert!(child.receipt.is_none());
        assert!(matches!(
            child.admission.owner,
            EffectOwner::Tool {
                execution: None,
                ..
            }
        ));
    }
}

#[tokio::test]
async fn callback_skill_checkpoint_returns_reading_guidance_without_dispatch() {
    use owlagent_harness::{
        capability::builtin::{SkillRule, SkillTrigger, SkillsCapability},
        run::{EnvironmentSkillSource, RequestContext},
    };
    use sha2::{Digest, Sha256};
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join(".agents/skills/build");
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("SKILL.md");
    std::fs::write(&file, "Build carefully").unwrap();
    let source = EnvironmentSkillSource::new("local", vec![]).with_content_digest(
        owlagent_harness::environment::EnvironmentFileRef {
            alias: "workspace".into(),
            path: file
                .to_str()
                .unwrap()
                .replace(std::path::MAIN_SEPARATOR, "/"),
        },
        Sha256::digest("Build carefully").into(),
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let agent = builder()
        .output_text()
        .capability(CodeActCapability::new([CodeActRunner::Inline]))
        .capability(SkillsCapability {
            rules: vec![SkillRule {
                trigger: SkillTrigger::Tool("write".into()),
                skill: "build".into(),
            }],
        })
        .tool(counting_tool(eligible("write"), &calls, true))
        .build()
        .unwrap();
    let host = TestHost::new(model([
        argument_turn("run_code", &inline(&json!([{"op":"assert_call", "name":"write", "args":{}, "pointer":"/content/0/text", "expected":"Read \"build\" with read_skill before retrying this operation."}]))),
        argument_turn("read_skill", &json!({"name":"build"})),
        argument_turn("run_code", &inline(&json!([{"op":"call", "name":"write"}]))),
        text("finished"),
    ])).with_execution(Arc::new(TestExecution::default()), false);
    let bindings = host
        .bindings()
        .0
        .with_workspace(root.path())
        .unwrap()
        .with_request_context(RequestContext {
            environment_skills: vec![Arc::new(source)],
            ..Default::default()
        })
        .with_codeact_runtime(Arc::new(Runtime::default()));
    let result = agent.run(input()).host(bindings).await.unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
    assert_eq!(
        disposition(&reply_group(&result, 0)[0]),
        &CallDisposition::Returned
    );
    let group = reply_group(&result, 1);
    let RequestPart::ToolReturn(read) = &group[0] else {
        panic!("read skill")
    };
    assert_eq!(read.annotations["owlagent.cold_start"], "preserve");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

fn assert_discovered_targets(result: &RunResult<String>) {
    let discovery = owlagent_harness::capability::builtin::ToolDiscoveryCapability::default();
    let owlagent_core::BytesValue::Inline(state) =
        &result.outcome.state().get(discovery.id()).unwrap().payload
    else {
        panic!("expected discovery state")
    };
    let entries: Vec<Value> = serde_json::from_slice(state).unwrap();
    for target in ["write", "member", "save_object", "run_code"] {
        assert!(
            entries.iter().any(
                |entry| entry["identity"].as_str().unwrap().ends_with(target)
                    && entry.get("pending").is_none()
            ),
            "{target}: {entries:?}"
        );
    }
    assert_eq!(entries.len(), 4);
}
