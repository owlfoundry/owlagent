use owlagent_core::{
    CallDisposition, CallReply, Content, EffectDisposition, InputId, InputKey, InputSource,
    SafeFailure, TerminalEffectOutcome,
};
use owlagent_model::{
    FinishReason, PartKind, PartValue, ProviderEvent,
    testing::{ScriptedModel, Step, StepBarrier},
};

use crate::{
    Agent, HarnessBuilder, HarnessRunResult, RunInput,
    capability::{Capability, CapabilityId, CapabilityRequirements, ResourceRequirement},
    checkpoint::{BoundaryKind, CheckpointCandidate, Frontier, RestoreRequest},
    composition::{ModelCostPolicy, OutputContract},
    run::{AgentContext, HostConfiguration, RunDisposition, RunOverrides},
    testing::{BlobFault, CutFault, ExecutionEvent, GateFault, TestExecution, TestHost},
    tools::{
        ApprovalDecision, DeferredFeedback, DeferredToolEntry, DeferredToolResume,
        ExecutionControl, ExecutionObligation, ExecutionStatus, PermissionMode, ReplayEligibility,
        RetainedResult, ReviewAction, ReviewPolicy, ToolExecutionRuntime, ToolPermissions,
        ToolReviewer,
    },
};

use super::*;

fn input() -> RunInput {
    RunInput {
        key: InputKey {
            source: InputSource::new("environment"),
            input_id: InputId::new("start"),
        },
        content: vec![Content::Text("Run fixture tool.".into())],
    }
}

fn text(value: &str) -> Vec<Step> {
    vec![
        Step::Emit(ProviderEvent::PartStart {
            id: 1,
            kind: PartKind::Text,
        }),
        Step::Emit(ProviderEvent::PartEnd {
            id: 1,
            value: Some(PartValue::Text(value.into())),
        }),
        Step::Emit(ProviderEvent::Finished {
            reason: FinishReason::Stop,
            safe_detail: None,
        }),
    ]
}

fn tool(name: &str, arguments: &Value) -> Vec<Step> {
    vec![
        Step::Emit(ProviderEvent::PartStart {
            id: 1,
            kind: PartKind::FunctionCall {
                name: name.into(),
                provider_call_id: None,
            },
        }),
        Step::Emit(ProviderEvent::PartEnd {
            id: 1,
            value: Some(PartValue::Arguments(arguments.to_string())),
        }),
        Step::Emit(ProviderEvent::Finished {
            reason: FinishReason::ToolRequest,
            safe_detail: None,
        }),
    ]
}

fn model(turns: impl IntoIterator<Item = Vec<Step>>) -> Arc<ScriptedModel> {
    Arc::new(ScriptedModel::from_steps(turns))
}

fn builder() -> HarnessBuilder<(), String> {
    HarnessBuilder::new("environment-test")
        .default_dependencies(|| ())
        .cost_policy(ModelCostPolicy::Disabled)
        .output(OutputContract::text())
}

fn agent(mode: PermissionMode) -> Agent<(), String> {
    builder()
        .capability(Arc::new(EnvironmentTools::default()))
        .tool_permissions(ToolPermissions {
            default: mode,
            ..ToolPermissions::default()
        })
        .build()
        .unwrap()
}

fn host_config() -> HostConfiguration {
    HostConfiguration {
        deferred_tools_supported: true,
        ..HostConfiguration::default()
    }
}

fn overrides() -> RunOverrides {
    RunOverrides {
        deferred_tools: Some(true),
        ..RunOverrides::default()
    }
}

fn head(host: &TestHost, result: &HarnessRunResult<String>) -> Arc<CheckpointCandidate> {
    host.checkpoints()
        .head(&result.outcome.identity().history)
        .unwrap()
}

fn failed(result: &HarnessRunResult<String>) -> &str {
    let RunDisposition::Failed(error) = result.outcome.disposition() else {
        panic!("expected failure, got {:?}", result.outcome.disposition())
    };
    &error.code
}

fn approved(cut: &Arc<CheckpointCandidate>, authorized_override: Option<Value>) -> RestoreRequest {
    let batch = cut.state().deferred.as_ref().unwrap();
    let mut request = RestoreRequest::new(cut.clone());
    request.deferred = Some(DeferredToolResume {
        scope: batch.scope.clone(),
        response_id: batch.response_id.clone(),
        batch_id: batch.batch_id.clone(),
        entries: vec![DeferredToolEntry {
            request_id: batch.targets[0].request.request_id.clone(),
            occurrence: batch.targets[0].request.occurrence.clone(),
            feedback: DeferredFeedback::Approval(ApprovalDecision::Approve {
                authorized_override,
                decision_ref: "ok".into(),
            }),
        }],
    });
    request
}

const CREDENTIAL_COMMAND: &str = "TOKEN=fixture-private-token echo fixture";

#[tokio::test]
async fn shell_review_without_a_safe_projection_uses_the_failure_policy() {
    for on_failure in [ReviewAction::Deny, ReviewAction::Ask] {
        let provider = Provider::new("inert", &[Action::Shell]);
        let script = model([
            tool("shell_exec", &json!({"command":CREDENTIAL_COMMAND})),
            text("done"),
        ]);
        let host =
            TestHost::new(script.clone()).with_execution(Arc::new(TestExecution::default()), false);
        let (bindings, _) = host
            .checkpoint_bindings()
            .0
            .with_tool_reviewer(ToolReviewer::default())
            .with_environment(MountCatalog::new([provider.mount("work")], None).unwrap());
        let runner = builder()
            .capability(Arc::new(EnvironmentTools::default()))
            .tool_permissions(ToolPermissions {
                default: PermissionMode::Review,
                ..ToolPermissions::default()
            })
            .tool_review_policy(ReviewPolicy {
                on_failure,
                ..ReviewPolicy::default()
            })
            .build()
            .unwrap();
        let expected_requests = if on_failure == ReviewAction::Deny {
            2
        } else {
            1
        };
        let result = runner
            .run(
                (),
                input(),
                bindings.with_host_configuration(host_config()),
                overrides(),
            )
            .await
            .unwrap();
        assert_eq!(
            script.received().len(),
            expected_requests,
            "no reviewer request"
        );
        if on_failure == ReviewAction::Deny {
            assert_eq!(result.output.as_deref(), Some("done"));
            let history = serde_json::to_string(&head(&host, &result).state().history).unwrap();
            assert!(history.contains("tool_review_denied"), "{history}");
        } else {
            let cut = head(&host, &result);
            let requests = cut
                .state()
                .deferred
                .as_ref()
                .expect("approval required")
                .public_requests();
            let public = serde_json::to_string(&requests.requests[0]).unwrap();
            assert!(!public.contains("fixture-private-token"));
        }
        assert_eq!(provider.record.starts.load(SeqCst), 0);
        assert_eq!(provider.record.opens.load(SeqCst), 0);
        assert_eq!(provider.record.shells.load(SeqCst), 0);
    }
}

#[tokio::test]
async fn review_assesses_host_shell_projection_and_redacted_structured_file_arguments() {
    let provider = Provider::new("inert", &[Action::Shell, Action::Write]);
    let script = model([
        tool(
            "shell_exec",
            &json!({"command":CREDENTIAL_COMMAND,"execution_timeout_ms":250}),
        ),
        text(r#"{"risk":"high"}"#),
        tool(
            "file_write",
            &json!({"path":"draft","text":"private-draft","overwrite":true}),
        ),
        text(r#"{"risk":"low"}"#),
        text("done"),
    ]);
    let host =
        TestHost::new(script.clone()).with_execution(Arc::new(TestExecution::default()), false);
    let (bindings, _) = host
        .checkpoint_bindings()
        .0
        .with_tool_reviewer(ToolReviewer::default())
        .with_environment(MountCatalog::new([provider.mount("work")], None).unwrap());
    let runner = builder()
        .capability(Arc::new(
            EnvironmentTools::default().with_shell_review_projection(|command| {
                (command == CREDENTIAL_COMMAND).then(|| json!({"operation":"print-fixture"}))
            }),
        ))
        .tool_permissions(ToolPermissions {
            default: PermissionMode::Review,
            ..ToolPermissions::default()
        })
        .build()
        .unwrap();
    let result = runner
        .run((), input(), bindings, RunOverrides::default())
        .await
        .unwrap();
    assert_eq!(result.output.as_deref(), Some("done"));
    let received = script.received();
    let shell = serde_json::to_string(received[1].0.history()).unwrap();
    for field in [
        "roles",
        "/native",
        "command_projection",
        "print-fixture",
        "execution_timeout_ms",
        "250",
    ] {
        assert!(shell.contains(field), "missing {field}: {shell}");
    }
    for private in [CREDENTIAL_COMMAND, "fixture-private-token"] {
        assert!(!shell.contains(private));
    }
    let write = serde_json::to_string(received[3].0.history()).unwrap();
    for field in ["roles", "/native/draft", "overwrite", "true", "bytes", "13"] {
        assert!(write.contains(field), "missing {field}: {write}");
    }
    assert!(!write.contains("private-draft") && !write.contains("fixture-private-token"));
    let history = serde_json::to_string(&head(&host, &result).state().history).unwrap();
    assert!(history.contains("tool_review_denied"), "{history}");
    assert_eq!(provider.record.shells.load(SeqCst), 0);
    assert_eq!(provider.record.writes.load(SeqCst), 1);
}

#[tokio::test]
async fn shell_retires_after_dispatch_without_claiming_it_never_ran() {
    let mut provider = Provider::new("original", &[Action::Shell, Action::Release]);
    let pause = Pause::new();
    provider.shelling = Some(pause.clone());
    provider.shell_process = true;
    let gate = Arc::new(TestExecution::default());
    let host = TestHost::new(model([
        tool("shell_exec", &json!({"command":"fixture"})),
        text("done"),
    ]))
    .with_execution(gate.clone(), false);
    let (bindings, control) = host
        .checkpoint_bindings()
        .0
        .with_environment(MountCatalog::new([provider.mount("work")], None).unwrap());
    let runner = agent(PermissionMode::Allow);
    let (_result, ()) = tokio::join!(
        Box::pin(runner.run((), input(), bindings, RunOverrides::default())),
        async {
            pause.reached().await;
            control
                .replace(Provider::new("new", &[Action::Shell]).mount("work"))
                .unwrap();
            pause.resume();
        }
    );
    let records = gate.gate_records();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].1.disposition, EffectDisposition::UnknownEffect);
    assert_eq!(provider.record.shells.load(SeqCst), 1);
    assert_eq!(provider.record.releases.load(SeqCst), 1);
}

#[tokio::test]
async fn review_cannot_redirect_to_new_incarnation() {
    let provider = Provider::new("reviewed", &[Action::Write]);
    let replacement = Provider::new("same-name-new-target", &[Action::Write]);
    let (mut review, pause) = StepBarrier::pair();
    let mut review_steps = text(r#"{"risk":"low"}"#);
    review_steps.insert(0, Step::Pause(pause));
    let model = model([
        tool("file_write", &json!({"path":"file","text":"private"})),
        review_steps,
        text("done"),
    ]);
    let host =
        TestHost::new(model.clone()).with_execution(Arc::new(TestExecution::default()), false);
    let (bindings, controller) = host
        .checkpoint_bindings()
        .0
        .with_tool_reviewer(ToolReviewer::default())
        .with_environment(MountCatalog::new([provider.mount("work")], None).unwrap());
    let agent = agent(PermissionMode::Review);
    let (result, ()) = tokio::join!(
        Box::pin(agent.run((), input(), bindings, RunOverrides::default())),
        async {
            tokio::time::timeout(Duration::from_secs(5), review.arrived())
                .await
                .unwrap()
                .unwrap();
            controller.replace(replacement.mount("work")).unwrap();
            assert!(review.release());
        }
    );
    let result = result.unwrap();
    assert_eq!(result.output.as_deref(), Some("done"));
    assert!(
        serde_json::to_string(head(&host, &result).state())
            .unwrap()
            .contains("environment_target_stale")
    );
    assert_eq!(provider.record.writes.load(SeqCst), 0);
    assert_eq!(replacement.record.opens.load(SeqCst), 0);
    assert!(
        !serde_json::to_string(model.received()[0].0.history())
            .unwrap()
            .contains("target-epoch")
    );
}

#[tokio::test]
async fn revoked_during_gate_is_not_dispatched() {
    let provider = Provider::new("work", &[Action::Write]);
    let allowed = Arc::new(AtomicBool::new(true));
    let permission = allowed.clone();
    let mut mount = provider.mount("work");
    mount.binding.authority = Arc::new(move |_| permission.load(SeqCst));
    let execution = Arc::new(TestExecution::default());
    execution.fault_gate(GateFault::PauseBeforeClaim);
    let host = TestHost::new(model([
        tool("file_write", &json!({"path":"x","text":"private"})),
        text("done"),
    ]))
    .with_execution(execution.clone(), false);
    let (bindings, _) = host
        .checkpoint_bindings()
        .0
        .with_environment(MountCatalog::new([mount], None).unwrap());
    let agent = agent(PermissionMode::Allow);
    let (result, ()) = tokio::join!(
        Box::pin(agent.run((), input(), bindings, RunOverrides::default())),
        async {
            execution.wait_for_gate().await;
            allowed.store(false, SeqCst);
            execution.resume_gate();
        }
    );
    let result = result.unwrap();
    assert_eq!(result.output.as_deref(), Some("done"));
    assert!(
        serde_json::to_string(head(&host, &result).state())
            .unwrap()
            .contains("not_dispatched")
    );
    assert_eq!(provider.record.writes.load(SeqCst), 0);
}

#[tokio::test]
async fn invalid_file_pages_do_not_prepare_or_contact_the_provider() {
    let provider = Provider::new("work", &[Action::List, Action::Search]);
    for (action, args) in [
        ("file_list", json!({"limit": 0})),
        ("file_search", json!({"limit": 0, "literal": "x"})),
        ("file_list", json!({"limit": 257})),
        ("file_search", json!({"limit": 257, "literal": "x"})),
        ("file_search", json!({"line_bytes": 0, "literal": "x"})),
    ] {
        let host = TestHost::new(model([tool(action, &args), text("done")]))
            .with_execution(Arc::new(TestExecution::default()), false);
        let (bindings, _) = host
            .checkpoint_bindings()
            .0
            .with_environment(MountCatalog::new([provider.mount("work")], None).unwrap());
        let result = Box::pin(agent(PermissionMode::Allow).run(
            (),
            input(),
            bindings,
            RunOverrides::default(),
        ))
        .await
        .unwrap();
        assert_eq!(
            result.output.as_deref(),
            Some("done"),
            "{action} {args}: {:?}",
            result.outcome.disposition()
        );
        let history = serde_json::to_string(&head(&host, &result).state().history).unwrap();
        assert!(
            history.contains("environment_limit"),
            "{action} {args}: {history}"
        );
    }
    assert_eq!(provider.record.starts.load(SeqCst), 0);
    assert_eq!(provider.record.opens.load(SeqCst), 0);
}

#[tokio::test]
async fn pinned_model_write_rechecks_revocation_after_the_native_write_queue() {
    let dir = tempfile::tempdir().unwrap();
    let mut mount = local_mount(&dir, "work");
    let model_thread = std::thread::current().id();
    let reached = Arc::new(Semaphore::new(0));
    let (release, waiting) = std::sync::mpsc::channel();
    let waiting = Mutex::new(waiting);
    let allowed = Arc::new(AtomicBool::new(true));
    mount.binding.authority = Arc::new({
        let reached = reached.clone();
        let allowed = allowed.clone();
        let entered = AtomicBool::new(false);
        move |use_| {
            let path = use_.path.unwrap_or_default();
            if path.ends_with("first")
                && std::thread::current().id() != model_thread
                && !entered.swap(true, SeqCst)
            {
                reached.add_permits(1);
                waiting
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(3))
                    .unwrap();
            }
            !path.ends_with("second") || allowed.load(SeqCst)
        }
    });
    let (owner, _) = live([mount], None);
    let prepare_write = |path| {
        prepare(
            owner.view(),
            Action::Write,
            json!({"path":path,"text":"data"}),
        )
    };
    let first = prepare_write("first").await.unwrap().pin(false).unwrap();
    let second = prepare_write("second").await.unwrap().pin(false).unwrap();
    let first = tokio::spawn(first.run(CancellationToken::new()));
    tokio::time::timeout(Duration::from_secs(2), reached.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let cancel = CancellationToken::new();
    let mut queued = Box::pin(second.run(cancel.clone()));
    std::future::poll_fn(|cx| {
        assert!(queued.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    allowed.store(false, SeqCst);
    release.send(()).unwrap();
    first.await.unwrap().unwrap();
    assert!(matches!(queued.await, Err(EnvironmentError::Denied)));
    assert!(!cancel.is_cancelled());
    assert!(dir.path().join("first").is_file());
    assert!(!dir.path().join("second").exists());
    close(&owner).await;
}

#[derive(Clone, Copy, Debug)]
enum ResumeVariation {
    Same,
    NoContinuity,
    Default,
    Generation,
    WorkingDirectory,
    Override,
    CopyDestination,
    ReplayUnknown,
}

#[tokio::test]
async fn deferred_requires_identical_durable_routes_and_explicit_continuity_before_claim() {
    for variation in [
        ResumeVariation::Same,
        ResumeVariation::NoContinuity,
        ResumeVariation::Default,
        ResumeVariation::Generation,
        ResumeVariation::WorkingDirectory,
        ResumeVariation::Override,
        ResumeVariation::CopyDestination,
        ResumeVariation::ReplayUnknown,
    ] {
        Box::pin(approval_round_trip(variation)).await;
    }
}

fn assert_redacted(result: &HarnessRunResult<String>) {
    let public = serde_json::to_string(result.deferred.as_ref().unwrap()).unwrap();
    assert!(
        !public.contains("same-host-token")
            && !public.contains("target-epoch")
            && !public.contains("private")
    );
}

async fn approval_round_trip(variation: ResumeVariation) {
    let original = Provider::new("original", &[Action::Write, Action::CopySource]);
    let mut other = Provider::new("other", &[Action::Write, Action::CopyDestination]);
    let mut next = original.clone();
    let copy = matches!(variation, ResumeVariation::CopyDestination);
    let name = if copy { "file_copy" } else { "file_write" };
    let args = if copy {
        json!({"src":"/native/x","src_alias":"work","dst":"/native/x","dst_alias":"other"})
    } else {
        json!({"path":"file","text":"private"})
    };
    let checkpoint = Arc::new(TestExecution::default());
    let host =
        TestHost::new(model([tool(name, &args), text("done")])).with_execution(checkpoint, false);
    host.checkpoints()
        .set_deferred_incarnation("same-host-token");
    host.checkpoints()
        .allow_deferred_environment_continuity(!matches!(variation, ResumeVariation::NoContinuity));
    let original_catalog =
        MountCatalog::new([original.mount("work"), other.mount("other")], Some("work")).unwrap();
    let (bindings, _) = host
        .checkpoint_bindings()
        .0
        .with_host_configuration(host_config())
        .with_environment(original_catalog);
    let agent = agent(PermissionMode::Ask);
    let result = agent.run((), input(), bindings, overrides()).await.unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Suspended);
    assert_eq!(original.record.starts.load(SeqCst), 0);
    assert_eq!(original.record.opens.load(SeqCst), 0);
    assert_eq!(other.record.opens.load(SeqCst), 0);
    assert_redacted(&result);
    let cut = head(&host, &result);
    let batch = cut.state().deferred.as_ref().unwrap();
    assert_eq!(batch.targets[0].incarnation, "same-host-token");
    if matches!(variation, ResumeVariation::ReplayUnknown) {
        host.checkpoints().set_replay_eligibility(
            batch.targets[0].request.request_id.clone(),
            ReplayEligibility::Unknown,
        );
    }
    let request = approved(
        &cut,
        matches!(variation, ResumeVariation::Override)
            .then(|| json!({"path":"file","text":"other"})),
    );
    if matches!(variation, ResumeVariation::Generation) {
        next.descriptor.target.generation = "different-generation".into();
    }
    if copy {
        other.descriptor.target.generation = "different-destination".into();
    }
    let default = if matches!(variation, ResumeVariation::Default) {
        "other"
    } else {
        "work"
    };
    let mut successor = next.mount("work");
    if matches!(variation, ResumeVariation::WorkingDirectory) {
        successor.working_directory = Some("/native/other-cwd".into());
    }
    let catalog = MountCatalog::new([successor, other.mount("other")], Some(default)).unwrap();
    let (bindings, _) = host
        .successor_bindings(&cut)
        .unwrap()
        .0
        .with_host_configuration(host_config())
        .with_environment(catalog);
    let result = agent
        .run_from((), request, bindings, overrides())
        .await
        .unwrap();
    if matches!(variation, ResumeVariation::Same) {
        assert_eq!(result.output.as_deref(), Some("done"));
        assert_eq!(host.checkpoints().deferred_claims(), 1);
        assert_eq!(original.record.writes.load(SeqCst), 1);
    } else {
        assert_eq!(
            failed(&result),
            if matches!(variation, ResumeVariation::ReplayUnknown) {
                "deferred_replay_unproven"
            } else {
                "deferred_environment_changed"
            },
            "{variation:?}"
        );
        assert_eq!(host.checkpoints().deferred_claims(), 0);
        assert_eq!(original.record.writes.load(SeqCst), 0);
        assert_eq!(other.record.writes.load(SeqCst), 0);
        assert_eq!(original.record.reads.load(SeqCst), 0);
    }
}

struct CwdOnOpen(Provider);

impl EnvironmentSource for CwdOnOpen {
    fn descriptor(&self) -> EnvironmentDescriptor {
        let mut descriptor = self.0.descriptor.clone();
        descriptor.cwd.clear();
        descriptor
    }

    fn validate_state(
        &self,
        binding: &EnvironmentBinding,
        state: Option<&PortableState>,
    ) -> Result<()> {
        self.0.validate_state(binding, state)
    }

    fn ensure_ready(
        &self,
        state: Option<PortableState>,
        cancel: CancellationToken,
    ) -> ModelFuture<'_, Result<Box<dyn EnvironmentConnector>>> {
        self.0.ensure_ready(state, cancel)
    }
}

#[tokio::test]
async fn deferred_approval_recovers_hot_cwd_only_when_the_cold_target_matches() {
    for (cwd, continuity, succeeds) in [
        ("/native/hot", true, true),
        ("/native/drifted", true, false),
        ("/native/hot", false, false),
    ] {
        let mut original = Provider::new("same-target", &[Action::Stat, Action::Write]);
        original.descriptor.cwd = "/native/hot".into();
        let mut next = Provider::new("same-target", &[Action::Stat, Action::Write]);
        next.descriptor.cwd = cwd.into();
        let catalog = |provider: &Provider| {
            MountCatalog::new([mount(Arc::new(CwdOnOpen(provider.clone())), "work")], None).unwrap()
        };
        let gate = Arc::new(TestExecution::default());
        let host = TestHost::new(model([
            tool("file_stat", &json!({"path":"/native/marker"})),
            tool("file_write", &json!({"path":"file","text":"fixture"})),
            text("done"),
        ]))
        .with_execution(gate.clone(), false);
        host.checkpoints().set_deferred_incarnation("host");
        host.checkpoints()
            .allow_deferred_environment_continuity(continuity);
        let runner = builder()
            .capability(Arc::new(EnvironmentTools::default()))
            .tool_permissions(ToolPermissions {
                default: PermissionMode::Allow,
                rules: [("tool/environment/file_write".into(), PermissionMode::Ask)].into(),
            })
            .build()
            .unwrap();
        let (bindings, _) = host
            .checkpoint_bindings()
            .0
            .with_host_configuration(host_config())
            .with_environment(catalog(&original));
        let initial = runner
            .run((), input(), bindings, overrides())
            .await
            .unwrap();
        assert_eq!(initial.outcome.disposition(), &RunDisposition::Suspended);
        assert_eq!(original.record.opens.load(SeqCst), 1);
        assert_eq!(original.record.writes.load(SeqCst), 0);
        let cut = head(&host, &initial);
        let saved = cut.state().deferred.as_ref().unwrap().targets[0]
            .environment
            .as_ref()
            .unwrap();
        assert_eq!(
            saved.roles[0].path,
            Some(DurableOperand::Path("/native/hot/file".into())),
        );
        let (bindings, _) = host
            .successor_bindings(&cut)
            .unwrap()
            .0
            .with_host_configuration(host_config())
            .with_environment(catalog(&next));
        let result = runner
            .run_from((), approved(&cut, None), bindings, overrides())
            .await
            .unwrap();
        assert_eq!(next.record.opens.load(SeqCst), usize::from(continuity));
        assert_eq!(host.checkpoints().deferred_claims(), usize::from(succeeds));
        assert_eq!(next.record.writes.load(SeqCst), usize::from(succeeds));
        if succeeds {
            assert_eq!(result.output.as_deref(), Some("done"));
            let evidence = gate.gate_records().into_iter().find_map(|(record, _)| {
                let evidence: DurableEnvironmentEvidence =
                    serde_json::from_value((*record.effect.operands).clone()).ok()?;
                (evidence.action == Action::Write).then_some(evidence)
            });
            assert_eq!(evidence.unwrap().roles[0].path, saved.roles[0].path);
        } else {
            assert_eq!(failed(&result), "deferred_environment_changed");
        }
    }
}

struct EnterEnvironment {
    id: CapabilityId,
    fail: bool,
}

impl Capability for EnterEnvironment {
    fn id(&self) -> &CapabilityId {
        &self.id
    }
    fn requirements(&self) -> CapabilityRequirements {
        CapabilityRequirements {
            environment: ResourceRequirement::Required,
            ..CapabilityRequirements::default()
        }
    }
    fn on_run_enter<'a>(
        &'a self,
        ctx: AgentContext<'a>,
    ) -> ModelFuture<'a, std::result::Result<(), SafeFailure>> {
        Box::pin(async move {
            if self.fail {
                return Err(crate::failure(
                    owlagent_core::ErrorKind::CapabilityOrLifecycle,
                    "enter-failed",
                    "fixture",
                ));
            }
            let view = ctx.environment().unwrap();
            for alias in ["a", "b"] {
                call(
                    view.clone(),
                    Action::Stat,
                    json!({"alias":alias,"path":"file"}),
                )
                .await
                .unwrap();
            }
            Ok(())
        })
    }
}

#[tokio::test]
async fn enter_failure_closes_successful_acquisitions_in_reverse() {
    let first = Provider::new("first", &[Action::Stat]);
    let mut second = Provider::new("second", &[Action::Stat]);
    second.record = first.record.clone();
    let model = model([]);
    let host = TestHost::new(model.clone());
    let (bindings, _) = host
        .bindings()
        .0
        .with_environment(MountCatalog::new([first.mount("a"), second.mount("b")], None).unwrap());
    let agent = builder()
        .capability(Arc::new(EnterEnvironment {
            id: CapabilityId::new("a-enter"),
            fail: false,
        }))
        .capability(Arc::new(EnterEnvironment {
            id: CapabilityId::new("b-enter"),
            fail: true,
        }))
        .build()
        .unwrap();
    let result = agent
        .run((), input(), bindings, RunOverrides::default())
        .await
        .unwrap();
    assert_eq!(failed(&result), "enter-failed");
    assert_eq!(*first.record.closes.lock().unwrap(), ["second", "first"]);
    assert!(model.received().is_empty());
}

#[tokio::test]
async fn terminal_checkpoint_exports_before_close_and_restore_validates_blob() {
    let mut provider = Provider::new("stateful", &[Action::Stat]);
    provider.portable = Some(PortableState {
        version: 7,
        payload: BytesValue::Inline("checkpoint".into()),
        refs: Vec::new(),
    });
    let execution = Arc::new(TestExecution::default());
    let host = TestHost::new(model([
        tool("file_stat", &json!({"path":"file"})),
        text("done"),
    ]))
    .with_execution(execution, false);
    let mount = provider.mount("work");
    let (bindings, _) = host
        .checkpoint_bindings()
        .0
        .with_environment(MountCatalog::new([mount.clone()], None).unwrap());
    let agent = agent(PermissionMode::Allow);
    let result = agent
        .run((), input(), bindings, RunOverrides::default())
        .await
        .unwrap();
    let cut = head(&host, &result);
    assert_eq!(cut.kind(), BoundaryKind::Terminal);
    assert!(cut.state().environments.contains_key("work"));
    assert!(matches!(
        cut.state().environments["work"].payload,
        BytesValue::Ref(_)
    ));
    assert_eq!(*provider.record.closes.lock().unwrap(), ["stateful"]);
    let (bindings, _) = host
        .successor_bindings(&cut)
        .unwrap()
        .0
        .with_environment(MountCatalog::new([mount], None).unwrap());
    host.checkpoints().blobs().fault_next(BlobFault::Corrupt);
    let result = agent
        .run_from(
            (),
            RestoreRequest::new(cut),
            bindings,
            RunOverrides::default(),
        )
        .await
        .unwrap();
    assert_eq!(failed(&result), "checkpoint_restore_invalid");
    assert_eq!(provider.record.opens.load(SeqCst), 1);
}

struct CopyFixture {
    host: TestHost,
    gate: Arc<TestExecution>,
    source: Provider,
    destination: Provider,
}

impl CopyFixture {
    fn new() -> Self {
        let gate = Arc::new(TestExecution::default());
        let host = TestHost::new(model([
            tool(
                "file_copy",
                &json!({"src":"x","dst":"/native/x","dst_alias":"destination","overwrite":true}),
            ),
            text("done"),
        ]))
        .with_execution(gate.clone(), false);
        host.checkpoints().set_deferred_incarnation("host");
        host.checkpoints()
            .allow_deferred_environment_continuity(true);
        let mut source = Provider::new("working-source", &[Action::CopySource]);
        source.descriptor.cwd = "/native/current".into();
        Self {
            host,
            gate,
            source,
            destination: Provider::new("target-destination", &[Action::CopyDestination]),
        }
    }

    fn catalog(&self) -> MountCatalog {
        let mut src = self.source.mount("source");
        src.working_directory = Some("/native/current".into());
        src.binding.configuration_revision = "source-config".into();
        let mut dst = self.destination.mount("destination");
        dst.binding.authority_revision = "destination-grant".into();
        MountCatalog::new([src, dst], Some("source")).unwrap()
    }

    async fn first(&self, runner: &Agent<(), String>) -> HarnessRunResult<String> {
        let (bindings, _) = self
            .host
            .checkpoint_bindings()
            .0
            .with_host_configuration(host_config())
            .with_environment(self.catalog());
        runner
            .run((), input(), bindings, overrides())
            .await
            .unwrap()
    }

    async fn resume(
        &self,
        runner: &Agent<(), String>,
        cut: &Arc<CheckpointCandidate>,
    ) -> HarnessRunResult<String> {
        let (bindings, _) = self
            .host
            .successor_bindings(cut)
            .unwrap()
            .0
            .with_host_configuration(host_config())
            .with_environment(self.catalog());
        runner
            .run_from((), approved(cut, None), bindings, overrides())
            .await
            .unwrap()
    }
}

#[tokio::test]
async fn gate_and_before_effect_share_both_canonical_copy_roles() {
    for mode in [PermissionMode::Allow, PermissionMode::Ask] {
        let mut fixture = CopyFixture::new();
        fixture.source.effect_session = Some("source-private-session".into());
        fixture.destination.effect_session = Some("destination-private-session".into());
        let runner = agent(mode);
        let initial = fixture.first(&runner).await;
        let result = if mode == PermissionMode::Ask {
            assert_eq!(initial.outcome.disposition(), &RunDisposition::Suspended);
            assert_eq!(fixture.source.record.opens.load(SeqCst), 0);
            assert_eq!(fixture.destination.record.opens.load(SeqCst), 0);
            fixture
                .resume(&runner, &head(&fixture.host, &initial))
                .await
        } else {
            initial
        };
        assert_eq!(result.output.as_deref(), Some("done"));
        let records = fixture.gate.gate_records();
        assert_eq!(records.len(), 1);
        let effect = &records[0].0.effect;
        let evidence: DurableEnvironmentEvidence =
            serde_json::from_value((*effect.operands).clone()).unwrap();
        assert_eq!(evidence.action, Action::CopyDestination);
        assert_eq!(evidence.parameters, json!({"overwrite":true}));
        let [source, destination] = evidence.roles.as_slice() else {
            panic!("expected both roles")
        };
        assert_eq!(source.action, Action::CopySource);
        assert_eq!(source.session.as_deref(), Some("source-private-session"));
        assert_eq!(
            destination.session.as_deref(),
            Some("destination-private-session")
        );
        assert_eq!(effect.target.session, destination.session);
        assert!(!effect.proposal.to_string().contains("private-session"));
        assert_eq!(
            fixture
                .destination
                .record
                .write_operations
                .lock()
                .unwrap()
                .as_slice(),
            std::slice::from_ref(&effect.operation)
        );
        assert_eq!(source.alias, "source");
        assert_eq!(source.root, "/native");
        assert_eq!(
            source.path,
            Some(super::super::DurableOperand::Path(
                "/native/current/x".into()
            ))
        );
        assert_eq!(source.cwd, None);
        assert_eq!(source.target, fixture.source.descriptor.target);
        assert_eq!(source.configuration_revision, "source-config");
        assert_eq!(source.authority_revision, "grant");
        assert_eq!(destination.target, fixture.destination.descriptor.target);
        assert_eq!(
            destination.path,
            Some(super::super::DurableOperand::Path("/native/x".into()))
        );
        assert_eq!(destination.configuration_revision, "cfg");
        assert_eq!(destination.authority_revision, "destination-grant");
        assert_eq!(effect.proposal["requested"]["src"], "x");
        let before = fixture
            .host
            .checkpoints()
            .retained()
            .into_iter()
            .find(|cut| cut.kind() == BoundaryKind::BeforeEffect)
            .unwrap();
        let Frontier::BeforeEffect { effect: snapshot } = &before.state().frontier else {
            unreachable!()
        };
        assert_eq!(snapshot.operands, effect.operands);
        assert_eq!(snapshot.target, effect.target);
    }
}

#[tokio::test]
async fn copy_does_not_write_after_approval_is_revoked_during_the_read() {
    let mut fixture = CopyFixture::new();
    let reading = Pause::new();
    fixture.source.reading = Some(reading.clone());
    let runner = agent(PermissionMode::Ask);
    let initial = fixture.first(&runner).await;
    let cut = head(&fixture.host, &initial);
    let (result, ()) = tokio::join!(Box::pin(fixture.resume(&runner, &cut)), async {
        reading.reached().await;
        fixture.host.checkpoints().revoke_deferred_decisions(true);
        reading.resume();
    });
    assert_eq!(result.output.as_deref(), Some("done"));
    assert_eq!(fixture.source.record.reads.load(SeqCst), 1);
    assert_eq!(fixture.destination.record.writes.load(SeqCst), 0);
    let recorded = fixture.gate.gate_records().pop().unwrap().1;
    let Some(CallReply::Return(reply)) = recorded.reply.as_deref() else {
        panic!("expected copy result")
    };
    assert!(
        matches!(&reply.disposition, CallDisposition::Failed(error) if error.code == "environment_copy_not_written")
    );
}

#[tokio::test]
async fn nested_borrow_uses_parent_execution_without_exporting_it() {
    let mut provider = Provider::new("stateful", &[Action::Stat, Action::Write]);
    provider.portable = Some(PortableState {
        version: 7,
        payload: BytesValue::Inline("parent state".into()),
        refs: Vec::new(),
    });
    let (owner, _) = live([provider.mount("work")], None);
    let parent = owner.view();
    let id = parent.outline().mounts[0].id;
    let child = parent
        .borrow(
            BTreeSet::from([id]),
            Some(id),
            BTreeSet::from([Action::Stat]),
        )
        .unwrap();
    let grandchild = child
        .borrow(
            BTreeSet::from([id]),
            Some(id),
            BTreeSet::from([Action::Stat, Action::Write]),
        )
        .unwrap();
    assert_eq!(
        grandchild.outline().mounts[0].actions,
        BTreeSet::from([Action::Stat])
    );
    let host = TestHost::new(model([
        tool("file_stat", &json!({"path":"file"})),
        text("done"),
    ]))
    .with_execution(Arc::new(TestExecution::default()), false);
    let bindings = host
        .checkpoint_bindings()
        .0
        .with_borrowed_environment(grandchild)
        .unwrap();
    let result = agent(PermissionMode::Allow)
        .run((), input(), bindings, RunOverrides::default())
        .await
        .unwrap();
    let checkpoint = head(&host, &result);
    assert_eq!(checkpoint.kind(), BoundaryKind::Terminal);
    assert!(checkpoint.state().environments.is_empty());
    assert_eq!(provider.record.snapshots.load(SeqCst), 0);
    assert_eq!(provider.record.opens.load(SeqCst), 1);
    assert_eq!(*provider.record.closes.lock().unwrap(), [] as [String; 0]);
    assert!(owner.snapshot().unwrap().contains_key("work"));
    close(&owner).await;
}

fn retain_unfinished_barrier(execution: &TestExecution, identity: &crate::run::RunIdentity) {
    use crate::{
        checkpoint::EffectFrontier,
        tools::{Admission, AdmissionKey, EffectOwner, EffectTarget, OrderingPolicy},
    };
    use owlagent_core::{CallKey, OccurrenceId, OperationId, ResponseId, TargetOccurrence};
    let effect = EffectFrontier {
        owner: EffectOwner::Tool {
            occurrence: TargetOccurrence {
                call: CallKey {
                    response_id: ResponseId::new("prior"),
                    ordinal: 0,
                },
                path: vec![OccurrenceId::new("prior")],
            },
            execution: None,
        },
        target: EffectTarget {
            surface: "prior".into(),
            provider: None,
            device: None,
            generation: None,
            session: None,
        },
        method: "prior".into(),
        operands: Arc::new(json!({})),
        proposal: Arc::new(json!({})),
        decision: Arc::new(json!({})),
        operation: OperationId::new("prior-barrier"),
    };
    execution
        .ordering(&identity.history.thread_id)
        .reserve(&Admission {
            key: AdmissionKey {
                scope: identity.history.clone(),
                owner: effect.owner.clone(),
            },
            origin: identity.clone(),
            policy: OrderingPolicy::Barrier,
            effect: Arc::new(effect),
        })
        .unwrap();
}

#[tokio::test]
async fn process_release_cleanup_failure_is_not_recorded_as_undispatched() {
    Box::pin(assert_release_cleanup_failure(
        EnvironmentError::Cleanup,
        "environment_cleanup_unsettled",
    ))
    .await;
}

#[tokio::test]
async fn process_release_io_preserves_unknown_effect_and_original_cleanup_failure() {
    Box::pin(assert_release_cleanup_failure(
        EnvironmentError::Io,
        "environment_io",
    ))
    .await;
}

async fn assert_release_cleanup_failure(error: EnvironmentError, code: &str) {
    let mut provider = Provider::new("parent", &[Action::Shell, Action::Release]);
    provider.shell_process = true;
    provider.release_error = Some(error);
    let (owner, _) = live([provider.mount("work")], None);
    let parent = owner.view();
    let id = parent.outline().mounts[0].id;
    let narrowed = parent
        .borrow(
            BTreeSet::from([id]),
            Some(id),
            BTreeSet::from([Action::Shell, Action::Release]),
        )
        .unwrap();
    let execution = Arc::new(TestExecution::default());
    let host = TestHost::new(model([])).with_execution(execution.clone(), false);
    let mut bindings = host
        .bindings()
        .0
        .with_borrowed_environment(narrowed)
        .unwrap();
    let child = bindings.borrowed_environment.as_ref().unwrap().clone();
    let launched = call(child, Action::Shell, json!({"command":"fixture"}))
        .await
        .unwrap();
    let script = model([
        tool(
            "process_release",
            &json!({"process_id":launched["process_id"]}),
        ),
        text("done"),
    ]);
    bindings.model = crate::run::ModelBinding::new(script, EgressPolicy::LocalOnly);
    let result = agent(PermissionMode::Allow)
        .run((), input(), bindings, RunOverrides::default())
        .await
        .unwrap();
    assert_eq!(
        execution.gate_records()[0].1.disposition,
        EffectDisposition::UnknownEffect
    );
    assert_eq!(provider.record.releases.load(SeqCst), 1);
    assert_eq!(result.outcome.cleanup_issues()[0].failure.code, code);
    close(&owner).await;
}

#[tokio::test(start_paused = true)]
async fn borrowed_run_processes_stay_private_poll_past_barriers_and_release_on_exit() {
    let mut provider = Provider::new(
        "parent",
        &[
            Action::Shell,
            Action::Inspect,
            Action::Wait,
            Action::Release,
            Action::Stat,
        ],
    );
    provider.shell_process = true;
    let (owner, _) = live([provider.mount("work")], None);
    let parent = owner.view();
    let id = parent.outline().mounts[0].id;
    let narrowed = parent
        .borrow(
            BTreeSet::from([id]),
            Some(id),
            Action::ALL.iter().copied().collect(),
        )
        .unwrap();
    // Generate the reference in this Run's binding, then drive the actual control tools
    // with a predecessor that remains open for the duration of this Run.
    let execution = Arc::new(TestExecution::default());
    let host = TestHost::new(model([])).with_execution(execution.clone(), false);
    let mut bindings = host
        .bindings()
        .0
        .with_borrowed_environment(narrowed.clone())
        .unwrap();
    let child = bindings.borrowed_environment.as_ref().unwrap().clone();
    let launched = call(child.clone(), Action::Shell, json!({"command":"fixture"}))
        .await
        .unwrap();
    let process = launched["process_id"].as_str().unwrap();
    let sibling = TestHost::new(model([]))
        .bindings()
        .0
        .with_borrowed_environment(narrowed.clone())
        .unwrap();
    for other in [parent.clone(), sibling.borrowed_environment.unwrap()] {
        assert_eq!(
            call(other, Action::Inspect, json!({"process_id":process})).await,
            Err(EnvironmentError::Stale)
        );
    }
    let script = model([
        tool("process_inspect", &json!({"process_id":process})),
        tool("process_wait", &json!({"process_id":process,"wait_ms":0})),
        text("done"),
    ]);
    bindings.model = crate::run::ModelBinding::new(script, EgressPolicy::LocalOnly);
    retain_unfinished_barrier(&execution, bindings.identity());
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        agent(PermissionMode::Allow).run((), input(), bindings, RunOverrides::default()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(result.output.as_deref(), Some("done"));
    assert_eq!(provider.record.polls.load(SeqCst), 2);
    assert_eq!(provider.record.releases.load(SeqCst), 1);
    let successor = host
        .thread_bindings(&result.outcome.identity().history)
        .0
        .with_borrowed_environment(narrowed)
        .unwrap();
    assert_eq!(
        call(
            successor.borrowed_environment.unwrap(),
            Action::Inspect,
            json!({"process_id":process})
        )
        .await,
        Err(EnvironmentError::Stale)
    );
    assert!(
        call(parent, Action::Stat, json!({"path":"test"}))
            .await
            .is_ok()
    );
    assert_eq!(*provider.record.closes.lock().unwrap(), [] as [String; 0]);
    close(&owner).await;
}

#[tokio::test]
async fn checkpoint_restore_never_rebinds_a_borrowed_process_reference() {
    let mut provider = Provider::new("parent", &[Action::Shell, Action::Inspect, Action::Release]);
    provider.shell_process = true;
    let (owner, _) = live([provider.mount("work")], None);
    let parent = owner.view();
    let id = parent.outline().mounts[0].id;
    let borrowed = parent
        .borrow(
            BTreeSet::from([id]),
            Some(id),
            Action::ALL.iter().copied().collect(),
        )
        .unwrap();
    let host = TestHost::new(model([text("first")]))
        .with_execution(Arc::new(TestExecution::default()), false);
    let bindings = host
        .checkpoint_bindings()
        .0
        .with_borrowed_environment(borrowed.clone())
        .unwrap();
    let started = call(
        bindings.borrowed_environment.clone().unwrap(),
        Action::Shell,
        json!({"command":"fixture"}),
    )
    .await
    .unwrap();
    let process = &started["process_id"];
    let runner = agent(PermissionMode::Allow);
    let first = runner
        .run((), input(), bindings, RunOverrides::default())
        .await
        .unwrap();
    let cut = head(&host, &first);
    let host = host.with_model(model([
        tool("process_inspect", &json!({"process_id":process})),
        text("resumed"),
    ]));
    let bindings = host
        .successor_bindings(&cut)
        .unwrap()
        .0
        .with_borrowed_environment(borrowed)
        .unwrap();
    let mut request = RestoreRequest::new(cut);
    let mut incoming = input();
    incoming.key.input_id = InputId::new("resume");
    request.input = Some(incoming);
    let result = runner
        .run_from((), request, bindings, RunOverrides::default())
        .await
        .unwrap();
    assert_eq!(result.output.as_deref(), Some("resumed"));
    let history = serde_json::to_string(&head(&host, &result).state().history).unwrap();
    assert!(history.contains("environment_target_stale"));
    assert_eq!(provider.record.polls.load(SeqCst), 0);
    assert_eq!(provider.record.releases.load(SeqCst), 1);
    assert_eq!(*provider.record.closes.lock().unwrap(), [] as [String; 0]);
    close(&owner).await;
}

#[derive(Clone, Copy)]
enum GateChange {
    None,
    Replace,
    Unmount,
    Revoke,
}

#[tokio::test(start_paused = true)]
async fn retained_shell_waiting_on_gate_survives_closure_but_not_target_change_or_revocation() {
    for change in [
        GateChange::None,
        GateChange::Replace,
        GateChange::Unmount,
        GateChange::Revoke,
    ] {
        Box::pin(retained_shell_at_gate(change)).await;
    }
}

async fn retained_shell_at_gate(change: GateChange) {
    let provider = Provider::new("original", &[Action::Shell]);
    let replacement = Provider::new("replacement", &[Action::Shell]);
    let allowed = Arc::new(AtomicBool::new(true));
    let grant = allowed.clone();
    let mut mount = provider.mount("work");
    mount.binding.authority = Arc::new(move |_| grant.load(SeqCst));
    let execution = Arc::new(TestExecution::default());
    execution.fault_gate(GateFault::PauseBeforeClaim);
    let host = TestHost::new(model([
        tool("shell_exec", &json!({"command":"run"})),
        text("done"),
    ]))
    .with_execution(execution.clone(), true);
    let (bindings, controller) = host
        .checkpoint_bindings()
        .0
        .with_environment(MountCatalog::new([mount], None).unwrap());
    let runner = agent(PermissionMode::Allow);
    let (result, ()) = tokio::join!(
        Box::pin(runner.run((), input(), bindings, RunOverrides::default())),
        async {
            execution.wait_for_gate().await;
            match change {
                GateChange::None => (),
                GateChange::Replace => {
                    controller.replace(replacement.mount("work")).unwrap();
                }
                GateChange::Unmount => {
                    controller.unmount("work").unwrap();
                }
                GateChange::Revoke => allowed.store(false, SeqCst),
            }
            tokio::time::advance(crate::environment::tools::FOREGROUND_WAIT).await;
        }
    );
    let result = result.unwrap();
    assert_eq!(result.output.as_deref(), Some("done"));
    assert_eq!(result.outcome.cleanup_issues(), []);
    assert!(provider.record.closes.lock().unwrap().is_empty());
    assert_eq!(provider.record.shells.load(SeqCst), 0);
    let control = retained_control(&result);
    execution.resume_gate();
    let executes = matches!(change, GateChange::None);
    assert_eq!(
        wait_execution(&execution, &control).await,
        if executes {
            ExecutionStatus::Succeeded
        } else {
            ExecutionStatus::Failed
        }
    );
    assert_eq!(provider.record.shells.load(SeqCst), usize::from(executes));
    assert_eq!(replacement.record.shells.load(SeqCst), 0);
    assert_eq!(*provider.record.closes.lock().unwrap(), ["original"]);
    assert_eq!(
        execution.gate_records()[0].1.disposition,
        if executes {
            SUCCEEDED
        } else {
            EffectDisposition::NotDispatched
        }
    );
}

const SUCCEEDED: EffectDisposition = EffectDisposition::Terminal {
    outcome: TerminalEffectOutcome::Succeeded,
};

fn retained_control(result: &HarnessRunResult<String>) -> ExecutionControl {
    let [ExecutionObligation::RetainedPending { execution, .. }] =
        result.execution_obligations.as_slice()
    else {
        panic!("expected one retained shell");
    };
    assert!(execution.as_str().starts_with("exec-"));
    ExecutionControl {
        caller: result.outcome.identity().clone(),
        execution: execution.clone(),
    }
}

async fn wait_execution(execution: &TestExecution, control: &ExecutionControl) -> ExecutionStatus {
    execution
        .wait(
            control,
            tokio::time::Instant::now().into_std() + Duration::from_secs(5),
        )
        .await
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn retained_cleanup_failure_does_not_rewrite_native_gate_evidence() {
    for (native_error, fail_close, disposition) in [
        (None, false, SUCCEEDED),
        (None, true, SUCCEEDED),
        (
            Some(EnvironmentError::UnknownEffect),
            true,
            EffectDisposition::UnknownEffect,
        ),
        (
            Some(EnvironmentError::Stale),
            true,
            EffectDisposition::NotDispatched,
        ),
    ] {
        Box::pin(retained_shell_round_trip(
            native_error,
            fail_close,
            disposition,
        ))
        .await;
    }
}

async fn retained_shell_round_trip(
    native_error: Option<EnvironmentError>,
    fail_close: bool,
    disposition: EffectDisposition,
) {
    let mut provider = Provider::new("native-shell", &[Action::Shell]);
    let shell = Pause::new();
    provider.shelling = Some(shell.clone());
    provider.shell_error = native_error;
    provider.fail_close = fail_close;
    let execution = Arc::new(TestExecution::default());
    let host = TestHost::new(model([
        tool("shell_exec", &json!({"command":"run"})),
        text("done"),
    ]))
    .with_execution(execution.clone(), true);
    let (bindings, controller) = host
        .checkpoint_bindings()
        .0
        .with_environment(MountCatalog::new([provider.mount("work")], None).unwrap());
    let runner = agent(PermissionMode::Allow);
    let (result, ()) = tokio::join!(
        Box::pin(runner.run((), input(), bindings, RunOverrides::default())),
        shell.reached()
    );
    let result = result.unwrap();
    assert_eq!(result.output.as_deref(), Some("done"));
    let control = retained_control(&result);
    assert!(provider.record.closes.lock().unwrap().is_empty());
    shell.resume();
    let status = wait_execution(&execution, &control).await;
    let expected = if !fail_close {
        ExecutionStatus::Succeeded
    } else if disposition == EffectDisposition::NotDispatched {
        ExecutionStatus::Failed
    } else {
        ExecutionStatus::Lost
    };
    assert_eq!(status, expected);
    assert_eq!(execution.gate_records()[0].1.disposition, disposition);
    assert_eq!(*provider.record.closes.lock().unwrap(), ["native-shell"]);
    if fail_close {
        if expected == ExecutionStatus::Lost {
            assert_eq!(
                execution.result(&control).await.unwrap(),
                RetainedResult::Lost
            );
        }
        assert_eq!(controller.take_cleanup_issues(), [EnvironmentError::Io]);
    } else {
        assert_eq!(
            controller.take_cleanup_issues(),
            [] as [EnvironmentError; 0]
        );
    }
    assert_eq!(provider.record.shells.load(SeqCst), 1);
    assert_eq!(
        execution
            .events()
            .iter()
            .filter(|event| matches!(event, ExecutionEvent::Admit))
            .count(),
        1
    );
    assert!(
        execution
            .events()
            .contains(&ExecutionEvent::Complete(control.execution))
    );
}

#[tokio::test(start_paused = true)]
async fn before_effect_cancellation_keeps_no_dispatch_proof_despite_failed_reservation_cleanup() {
    let mut provider = Provider::new("native-shell", &[Action::Shell]);
    provider.fail_close = true;
    let execution = Arc::new(TestExecution::default());
    let host = TestHost::new(model([tool("shell_exec", &json!({"command":"run"}))]))
        .with_execution(execution.clone(), true);
    let checkpoints = host.checkpoints();
    checkpoints.fault_next(BoundaryKind::BeforeEffect, CutFault::Pause);
    let (bindings, controller) = host
        .checkpoint_bindings()
        .0
        .with_host_configuration(HostConfiguration {
            required_boundaries: BTreeSet::from([BoundaryKind::BeforeEffect]),
            ..HostConfiguration::default()
        })
        .with_environment(MountCatalog::new([provider.mount("work")], None).unwrap());
    let cancel = bindings.cancellation.clone();
    let runner = agent(PermissionMode::Allow);
    let (result, ()) = tokio::join!(
        Box::pin(runner.run((), input(), bindings, RunOverrides::default())),
        async {
            checkpoints.wait_for_pause().await;
            controller.unmount("work").unwrap();
            cancel.cancel();
            checkpoints.resume_publish();
        }
    );
    let result = result.unwrap();
    let identity = result.outcome.identity().clone();
    let ordering = execution.ordering(&identity.history.thread_id);
    let snapshot = ordering.snapshot();
    let control = ExecutionControl {
        caller: identity,
        execution: snapshot.entries[0]
            .execution
            .clone()
            .expect("admitted before required cut"),
    };
    assert_eq!(
        wait_execution(&execution, &control).await,
        ExecutionStatus::Failed
    );
    assert_eq!(
        ordering.snapshot().entries[0].operations[0].disposition,
        Some(EffectDisposition::NotDispatched)
    );
    assert!(
        !execution
            .events()
            .iter()
            .any(|event| matches!(event, ExecutionEvent::Gate(_)))
    );
    assert_eq!(provider.record.shells.load(SeqCst), 0);
    assert!(
        controller
            .take_cleanup_issues()
            .contains(&EnvironmentError::Io)
            || result
                .outcome
                .cleanup_issues()
                .iter()
                .any(|issue| issue.failure.code == "environment_io")
    );
}

#[tokio::test(start_paused = true)]
async fn native_result_arriving_during_cancelled_cleanup_updates_the_original_gate() {
    let mut provider = Provider::new("native-shell", &[Action::Shell]);
    let shell = Pause::new();
    provider.shelling = Some(shell.clone());
    let execution = Arc::new(TestExecution::default());
    let host = TestHost::new(model([
        tool("shell_exec", &json!({"command":"run"})),
        text("done"),
    ]))
    .with_execution(execution.clone(), true);
    let (bindings, _) = host
        .checkpoint_bindings()
        .0
        .with_environment(MountCatalog::new([provider.mount("work")], None).unwrap());
    let runner = agent(PermissionMode::Allow);
    let (result, ()) = tokio::join!(
        Box::pin(runner.run((), input(), bindings, RunOverrides::default())),
        shell.reached()
    );
    let control = retained_control(&result.unwrap());
    execution.cancel(&control).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while !execution
            .events()
            .iter()
            .any(|event| matches!(event, ExecutionEvent::Record(_)))
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        execution.gate_records()[0].1.disposition,
        EffectDisposition::UnknownEffect
    );
    shell.resume();
    assert_eq!(
        wait_execution(&execution, &control).await,
        ExecutionStatus::Succeeded
    );
    assert_eq!(execution.gate_records()[0].1.disposition, SUCCEEDED);
    assert_eq!(*provider.record.closes.lock().unwrap(), ["native-shell"]);
}

#[tokio::test(start_paused = true)]
async fn cancelled_retained_close_waits_for_cleanup_and_keeps_timeout_and_late_failure() {
    let mut provider = Provider::new("native-shell", &[Action::Shell]);
    let shell = Pause::new();
    let closing = Pause::new();
    provider.shelling = Some(shell.clone());
    provider.closing = Some(closing.clone());
    provider.fail_close = true;
    let execution = Arc::new(TestExecution::default());
    let host = TestHost::new(model([
        tool("shell_exec", &json!({"command":"run"})),
        text("done"),
    ]))
    .with_execution(execution.clone(), true);
    let (bindings, controller) = host
        .checkpoint_bindings()
        .0
        .with_environment(MountCatalog::new([provider.mount("work")], None).unwrap());
    let runner = agent(PermissionMode::Allow);
    let (result, ()) = tokio::join!(
        Box::pin(runner.run((), input(), bindings, RunOverrides::default())),
        shell.reached()
    );
    let control = retained_control(&result.unwrap());
    shell.resume();
    closing.reached().await;
    assert_eq!(execution.gate_records()[0].1.disposition, SUCCEEDED);
    execution.cancel(&control).await.unwrap();
    tokio::time::advance(Duration::from_millis(500)).await;
    assert!(
        !execution
            .events()
            .contains(&ExecutionEvent::Complete(control.execution.clone()))
    );
    assert_eq!(
        controller.take_cleanup_issues(),
        [] as [EnvironmentError; 0]
    );
    assert_eq!(
        wait_execution(&execution, &control).await,
        ExecutionStatus::Lost
    );
    assert_eq!(
        controller.take_cleanup_issues(),
        [EnvironmentError::Cleanup]
    );
    closing.resume();
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let issues = controller.take_cleanup_issues();
            if !issues.is_empty() {
                assert_eq!(issues, [EnvironmentError::Io]);
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(execution.gate_records()[0].1.disposition, SUCCEEDED);
}

#[cfg(feature = "envd")]
#[tokio::test]
async fn stopped_envd_target_fails_readiness_without_replacing_it_or_admitting_an_effect() {
    use crate::environment::envd::{Envd, EnvdAccess, EnvdConfig, session::SessionPolicy};

    let starts = Arc::new(AtomicUsize::new(0));
    let provider = Envd::new(
        EnvdConfig {
            descriptor: Provider::new("stopped-device", &[Action::Stat]).descriptor,
            policy: SessionPolicy {
                configuration: json!({"working_directory":"/native"}),
                path_style: "posix".into(),
                required_methods: vec!["file.stat".into()],
                check: Arc::new(|_| true),
            },
            shell_profile: None,
        },
        Arc::new({
            let starts = starts.clone();
            move |restored, _| -> ModelFuture<'static, Result<EnvdAccess>> {
                assert!(restored.is_none());
                starts.fetch_add(1, SeqCst);
                Box::pin(async { Err(EnvironmentError::Unavailable) })
            }
        }),
    )
    .unwrap();
    let catalog =
        MountCatalog::new([mount(Arc::new(provider), "stopped")], Some("stopped")).unwrap();
    let gate = Arc::new(TestExecution::default());
    let host = TestHost::new(model([
        tool("file_stat", &json!({"path":"file"})),
        text("done"),
    ]))
    .with_execution(gate.clone(), false);
    let (bindings, _) = host
        .checkpoint_bindings()
        .0
        .with_host_configuration(host_config())
        .with_environment(catalog);
    assert_eq!(starts.load(SeqCst), 0);
    let result = agent(PermissionMode::Allow)
        .run((), input(), bindings, overrides())
        .await
        .unwrap();
    assert_eq!(result.output.as_deref(), Some("done"));
    assert_eq!(starts.load(SeqCst), 1);
    assert_eq!(gate.gate_records().as_slice(), &[]);
}

mod desktop;
#[cfg(feature = "envd")]
mod envd_wire;
