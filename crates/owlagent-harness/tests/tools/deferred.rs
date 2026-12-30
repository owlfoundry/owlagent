use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration as StdDuration,
};

use futures_util::StreamExt;
use owlagent_core::BoxFuture;
use owlagent_core::{
    BatchId, CallKey, CallReply, EffectDisposition, FrontierEvidence, ObjectRef, PendingSlotKind,
    ResponseId, RetryPromptSource, TerminalEffectOutcome, ToolReturnPart, validate_history,
};
use owlagent_harness::{
    capability::{Capability, CapabilityId},
    checkpoint::{
        BoundaryKind, CheckpointCandidate, ExternalSettlement, ForkStores, ForkTarget, Frontier,
        RestoreRequest,
    },
    run::{AgentContext, HostConfiguration, RunBindings, RunEvent, RunMode, RunObservation},
    testing::{AdmitFault, CutFault, ExecutionEvent, GateFault},
    tools::{
        ApprovalDecision, ClientTool, ClientToolsCapability, ClientToolsInput, CloseStatus,
        DeferWhen, DeferredFeedback, DeferredToolResume, EffectEvidence, EffectGate, EffectIntent,
        EffectOwner, ExecutionControl, ExecutionStatus, ExternalContract, ExternalDelivery,
        ExternalResult, ModelToolReviewer, OrderingPolicy, ReplayEligibility, RetainedResult,
        ReviewAction, ReviewPolicy, ReviewRule, ThreadOrdering, ToolExecutionRuntime, ToolOverride,
        ToolPermissions, ToolPresentation, Toolset, UserInteractionCapability,
    },
};
use time::Duration;

use super::{feedback::reverse_feedback as feedback, *};

fn host_config() -> HostConfiguration {
    HostConfiguration {
        deferred_tools_supported: true,
        ..Default::default()
    }
}

pub(super) fn overrides() -> RunOverrides {
    RunOverrides {
        deferred_tools: Some(true),
        ..Default::default()
    }
}

pub(super) fn fresh(host: &TestHost) -> RunBindings<'static> {
    host.checkpoint_bindings()
        .0
        .replace_host_configuration(host_config())
}

fn new_ordering(cut: &CheckpointCandidate) -> Arc<ThreadOrdering> {
    Arc::new(ThreadOrdering::new(
        cut.state().history.scope.thread_id.clone(),
        Arc::new(|_, _| true),
    ))
}

pub(super) fn successor(host: &TestHost, cut: &CheckpointCandidate) -> RunBindings<'static> {
    host.successor_bindings(cut)
        .unwrap()
        .0
        .replace_host_configuration(host_config())
        .with_thread_ordering(new_ordering(cut))
}

fn failed(result: &RunResult<String>) -> &str {
    let RunDisposition::Failed(error) = result.outcome.disposition() else {
        panic!("expected failure, got {:?}", result.outcome.disposition());
    };
    &error.code
}

pub(super) fn head(host: &TestHost, result: &RunResult<String>) -> Arc<CheckpointCandidate> {
    host.checkpoints()
        .head(&result.outcome.identity().history)
        .unwrap()
}

fn mutate(name: &str, version: &str, grouped: bool, calls: &Arc<AtomicUsize>) -> Tool<()> {
    let mut d = ToolDeclaration::new(name, json!({"type":"object"}));
    version.clone_into(&mut d.version);
    d.permission = PermissionMode::Ask;
    if grouped {
        d.presentation.group = Some(ToolGroup {
            name: "ops".into(),
            description: "Operations".into(),
        });
    }
    counting_tool(d, calls, true)
}

fn mutate_agent(calls: &Arc<AtomicUsize>) -> Agent<(), String> {
    builder()
        .output(output_contract())
        .tool(mutate("write", "fixture", false, calls))
        .build()
        .unwrap()
}

pub(super) fn approving() -> DeferredFeedback {
    DeferredFeedback::Approval(ApprovalDecision::Approve {
        authorized_override: None,
        decision_ref: "fixture-consent".into(),
    })
}

fn external_result(value: Value) -> DeferredFeedback {
    DeferredFeedback::External(ExternalResult::Success {
        value,
        attachments: Vec::new(),
    })
}

pub(super) fn request(
    cut: &Arc<CheckpointCandidate>,
    decide: impl Fn(&str) -> DeferredFeedback,
) -> RestoreRequest {
    RestoreRequest {
        deferred: Some(feedback(cut, decide)),
        ..RestoreRequest::new(cut.clone())
    }
}

fn turn(calls: &[(&str, Value)], output: bool) -> Vec<Step> {
    let mut steps = Vec::new();
    for (id, (name, arguments)) in (10..).zip(calls) {
        steps.extend([call(id, name, false), close(id, arguments)]);
    }
    if output {
        steps.extend([
            call(2, "answer", true),
            close(2, &json!({"answer":"original"})),
            call(3, "answer", true),
            close(3, &json!({"answer":"unused"})),
        ]);
    }
    steps.push(finish(FinishReason::ToolRequest));
    steps
}

async fn issue(agent: &Agent<(), String>, host: &TestHost) -> RunResult<String> {
    let result = agent
        .run(input())
        .overrides(overrides())
        .host(fresh(host))
        .await
        .unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Suspended);
    let incomplete = result.into_output().unwrap_err();
    assert!(matches!(
        incomplete.result().view(),
        owlagent_harness::run::RunResultView::Deferred(_)
    ));
    assert!(incomplete.failure().is_none());
    incomplete.into_result()
}

async fn restore(
    agent: &Agent<(), String>,
    host: &TestHost,
    request: RestoreRequest,
) -> RunResult<String> {
    let bindings = successor(host, &request.cut);
    agent
        .resume(request)
        .overrides(overrides())
        .host(bindings)
        .await
        .unwrap()
}

#[tokio::test]
async fn denial_reason_is_bounded_untrusted_tool_content_and_never_dispatches() {
    let calls = Arc::new(AtomicUsize::new(0));
    let agent = mutate_agent(&calls);
    let host = TestHost::new(model([
        turn(&[("write", json!({}))], true),
        turn(&[], true),
    ]))
    .with_execution(Arc::new(TestExecution::default()), false);
    let issued = issue(&agent, &host).await;
    let cut = head(&host, &issued);
    let denial = |reason: String| {
        request(&cut, |_| {
            DeferredFeedback::Approval(ApprovalDecision::DenyWithReason {
                reason: reason.clone(),
            })
        })
    };
    let oversized = restore(&agent, &host, denial("é".repeat(2049))).await;
    assert!(matches!(
        oversized.outcome.disposition(),
        RunDisposition::Failed(_)
    ));
    assert_eq!(head(&host, &issued).cut_id(), cut.cut_id());

    let reason = "No workspace approval for this operation";
    let result = restore(&agent, &host, denial(reason.into())).await;
    assert!(result.output.is_some());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let settled = head(&host, &result);
    assert!(settled.state().history.messages.iter().any(|message| {
        matches!(message, owlagent_core::Message::Request(request) if request.parts.iter().any(|part| {
            matches!(part, owlagent_core::RequestPart::ToolReturn(reply)
                if reply.disposition == (owlagent_core::CallDisposition::Denied { reason: "approval_denied".into() })
                && reply.content == [owlagent_core::Content::Text(reason.into())])
        }))
    }));
}

pub(super) fn result_contract() -> ExternalContract {
    ExternalContract::new(
        "fixture",
        json!({"type":"object","required":["receipt"],"properties":{"receipt":{"type":"string"}}}),
        |value| {
            if value == json!({}) {
                Ok(value)
            } else {
                Err(failure("unexpected_external_arguments"))
            }
        },
        |_, result| match result {
            ExternalResult::Success { value, .. }
                if value
                    .as_object()
                    .is_some_and(|object| object.len() == 1 && value["receipt"].is_string()) =>
            {
                Ok(value.clone())
            }
            _ => Err(failure("unexpected_external_result")),
        },
    )
}

fn registered_external(name: &str) -> Tool<()> {
    let mut d = ToolDeclaration::new(name, json!({"type":"object"}));
    d.max_result_bytes = 2048;
    Tool::external(d, result_contract(), ExternalDelivery::Blocking)
}

fn client(delivery: ExternalDelivery) -> ClientToolsCapability {
    ClientToolsCapability::new(
        vec![ClientTool {
            source: "front".into(),
            name: "client".into(),
            description: "Return the client receipt".into(),
            schema: json!({"type":"object","additionalProperties":false}),
            delivery,
            metadata: BTreeMap::new(),
        }],
        true,
        |tool| {
            (tool.schema == json!({"type":"object","additionalProperties":false}))
                .then(result_contract)
        },
    )
}

fn question() -> Value {
    json!({"question":"  Pick    one  ","options":[" One "," Two "],"min_selections":1,"max_selections":1})
}

fn answer() -> DeferredFeedback {
    DeferredFeedback::External(ExternalResult::Answer(json!({"choices":[" One "]})))
}

#[tokio::test]
async fn deferred_resume_reuses_wrapped_proposals_and_validates_fresh_overrides() {
    use owlagent_harness::{
        capability::{Binding, Hooks},
        run::BindContext,
    };
    struct Normalize(CapabilityId, Arc<AtomicUsize>);
    impl Capability for Normalize {
        fn id(&self) -> &CapabilityId {
            &self.0
        }
        fn bind(self: Arc<Self>, _: BindContext<'_>) -> Result<Binding, SafeFailure> {
            Ok(Binding::new(Hooks::new().wrap_validate(move |mut call| {
                self.1.fetch_add(1, Ordering::SeqCst);
                if call.input.arguments == Some(json!({"reject":true})) {
                    return Box::pin(async { Err(failure("override_rejected")) });
                }
                assert_eq!(call.input.arguments, Some(json!({"remove":true})));
                call.input.arguments = Some(json!({}));
                call.proceed()
            })))
        }
    }
    for reject in [true, false] {
        let validations = Arc::new(AtomicUsize::new(0));
        let calls = Arc::new(AtomicUsize::new(0));
        let agent = builder()
            .output(output_contract())
            .capability(Normalize(
                CapabilityId::new("normalize"),
                validations.clone(),
            ))
            .tool(mutate("write", "fixture", false, &calls))
            .tool(registered_external("external"))
            .build()
            .unwrap();
        let host = TestHost::new(model([turn(
            &[
                ("write", json!({"remove":true})),
                ("external", json!({"remove":true})),
            ],
            true,
        )]))
        .with_execution(Arc::new(TestExecution::default()), false);
        let issued = issue(&agent, &host).await;
        let cut = head(&host, &issued);
        assert_eq!(validations.load(Ordering::SeqCst), 2);
        let feedback = request(&cut, |id| {
            if id.ends_with("/external") {
                external_result(json!({"receipt":"ok"}))
            } else if reject {
                DeferredFeedback::Approval(ApprovalDecision::Approve {
                    authorized_override: Some(json!({"reject":true})),
                    decision_ref: "override".into(),
                })
            } else {
                approving()
            }
        });
        let result = restore(&agent, &host, feedback).await;
        if reject {
            assert_eq!(failed(&result), "override_rejected");
        } else {
            assert_eq!(result.output.as_deref(), Some("original"));
        }
        assert_eq!(calls.load(Ordering::SeqCst), usize::from(!reject));
        assert_eq!(validations.load(Ordering::SeqCst), 2 + usize::from(reject));
    }
}

#[tokio::test]
async fn deferred_claim_race_lost_ack_duplicate_conflict_and_unknown() {
    let calls = Arc::new(AtomicUsize::new(0));
    let agent = mutate_agent(&calls);
    let execution = Arc::new(TestExecution::default());
    let host = TestHost::new(model([turn(
        &[("write", json!({"secret":"private-operand"}))],
        true,
    )]))
    .with_execution(execution.clone(), false);
    let issued = issue(&agent, &host).await;
    let cut = head(&host, &issued);
    let request = request(&cut, |_| approving());
    host.checkpoints().synchronize_claims(2);
    host.checkpoints()
        .fault_next(BoundaryKind::Waiting, CutFault::LoseAck);
    let left = successor(&host, &cut);
    let right = successor(&host, &cut);
    let (a, b) = tokio::join!(
        agent
            .resume(request.clone())
            .overrides(overrides())
            .host(left),
        agent
            .resume(request.clone())
            .overrides(overrides())
            .host(right)
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    let (winner, loser) = if a.output.is_some() { (a, b) } else { (b, a) };
    assert_eq!(winner.output.as_deref(), Some("original"));
    assert_eq!(failed(&loser), "deferred_claim_observed");
    assert_eq!(host.checkpoints().deferred_claims(), 1);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        execution
            .events()
            .iter()
            .filter(|event| matches!(event, ExecutionEvent::Gate(_)))
            .count(),
        1
    );
    assert_eq!(host.evidence().admissions.len(), 1);
    let winner_cut = head(&host, &winner);
    let duplicate = restore(&agent, &host, request.clone()).await;
    assert_eq!(failed(&duplicate), "deferred_claim_observed");
    let mut conflict = request;
    conflict.deferred.as_mut().unwrap().entries[0].feedback =
        DeferredFeedback::Approval(ApprovalDecision::Deny);
    assert_eq!(
        failed(&restore(&agent, &host, conflict).await),
        "checkpoint_rejected"
    );
    assert_eq!(head(&host, &winner).cut_id(), winner_cut.cut_id());

    let unknown_host = TestHost::new(model([turn(&[("write", json!({}))], true)]))
        .with_execution(execution, false);
    let issued = issue(&agent, &unknown_host).await;
    let cut = head(&unknown_host, &issued);
    unknown_host
        .checkpoints()
        .fault_next(BoundaryKind::Waiting, CutFault::Unknown);
    for _ in 0..2 {
        assert!(
            failed(
                &restore(
                    &agent,
                    &unknown_host,
                    super::deferred::request(&cut, |_| approving())
                )
                .await
            )
            .contains("unknown")
        );
        assert_eq!(head(&unknown_host, &issued).cut_id(), cut.cut_id());
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "exercise the entire rejection matrix against one untouched predecessor"
)]
async fn malformed_feedback_has_no_checkpoint_usage_or_execution_side_effects() {
    let calls = Arc::new(AtomicUsize::new(0));
    let agent = builder()
        .output(output_contract())
        .tool(mutate("write", "fixture", false, &calls))
        .tool(registered_external("external"))
        .capability_arc(Arc::new(UserInteractionCapability::new()))
        .build()
        .unwrap();
    let execution = Arc::new(TestExecution::default());
    let host = TestHost::new(model([turn(
        &[
            ("write", json!({})),
            ("external", json!({})),
            ("ask_user_question", question()),
        ],
        true,
    )]))
    .with_execution(execution.clone(), true);
    let issued = issue(&agent, &host).await;
    let cut = head(&host, &issued);
    let valid = feedback(&cut, |target| {
        if target.ends_with("/write") {
            approving()
        } else if target.ends_with("/external") {
            external_result(json!({"receipt":"ok"}))
        } else {
            answer()
        }
    });
    let index = |suffix: &str| {
        let id = &cut
            .state()
            .deferred
            .as_ref()
            .unwrap()
            .targets
            .iter()
            .find(|target| target.request.target.ends_with(suffix))
            .unwrap()
            .request
            .request_id;
        valid
            .entries
            .iter()
            .position(|entry| &entry.request_id == id)
            .unwrap()
    };
    let approval_index = index("/write");
    let question_index = index("/ask_user_question");
    let external_index = index("/external");
    let before = host.evidence();
    let offers = host.checkpoints().offers();
    for field in [
        "wrong_kind",
        "duplicate",
        "missing",
        "request_id",
        "occurrence",
        "answer",
        "size",
        "attachment",
    ] {
        let mut malformed = valid.clone();
        match field {
            "wrong_kind" => malformed.entries[external_index].feedback = approving(),
            "duplicate" => {
                malformed.entries[question_index] = valid.entries[external_index].clone();
            }
            "missing" => {
                malformed.entries.pop();
            }
            "request_id" => {
                malformed.entries[external_index].request_id = "closed-or-unknown".into();
            }
            "occurrence" => {
                malformed.entries[external_index].occurrence =
                    valid.entries[approval_index].occurrence.clone();
            }
            "answer" => {
                malformed.entries[question_index].feedback = DeferredFeedback::External(
                    ExternalResult::Answer(json!({"choices":["One","Other"]})),
                );
            }
            "size" => {
                malformed.entries[external_index].feedback =
                    external_result(json!({"receipt":"x".repeat(4096)}));
            }
            "attachment" => {
                let DeferredFeedback::External(ExternalResult::Success { attachments, .. }) =
                    &mut malformed.entries[external_index].feedback
                else {
                    unreachable!()
                };
                attachments.push(Content::Object {
                    reference: ObjectRef {
                        catalog_id: "foreign".into(),
                        object_id: "secret".into(),
                    },
                    media_type: None,
                    display_name: None,
                });
            }
            _ => unreachable!(),
        }
        let ordering = new_ordering(&cut);
        let result = agent
            .resume(RestoreRequest {
                resume_usage: true,
                deferred: Some(malformed),
                ..RestoreRequest::new(cut.clone())
            })
            .overrides(overrides())
            .host(successor(&host, &cut).with_thread_ordering(ordering.clone()))
            .await
            .unwrap();
        assert_ne!(failed(&result), "", "{field}");
        assert!(result.deferred.is_none());
        assert_eq!(head(&host, &issued).cut_id(), cut.cut_id());
        assert_eq!(host.checkpoints().offers(), offers);
        assert_eq!(host.evidence().writers, before.writers);
        assert_eq!(host.evidence().offers, before.offers);
        assert_eq!(host.evidence().admissions.len(), before.admissions.len());
        assert_eq!(execution.events(), []);
        assert_eq!(ordering.snapshot().high_water, 0);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
    let resumed = restore(
        &agent,
        &host,
        RestoreRequest {
            resume_usage: true,
            deferred: Some(valid),
            ..RestoreRequest::new(cut.clone())
        },
    )
    .await;
    assert_eq!(resumed.output.as_deref(), Some("original"));
    assert_eq!(
        host.evidence()
            .writers
            .get(&cut.usage_snapshot().scope.usage_id),
        Some(&resumed.outcome.identity().run_id)
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn affected_routes_are_fixed_but_unrelated_member_changes_are_allowed() {
    for grouped in [false, true] {
        let calls = Arc::new(AtomicUsize::new(0));
        let execution = Arc::new(TestExecution::default());
        let agent = builder()
            .output(output_contract())
            .tool(mutate("write", "original", grouped, &calls))
            .build()
            .unwrap();
        let (name, arguments) = if grouped {
            (
                "call_tool",
                json!({"group":"ops","name":"write","arguments":{}}),
            )
        } else {
            ("write", json!({}))
        };
        let host = TestHost::new(model([turn(&[(name, arguments)], true)]))
            .with_execution(execution.clone(), false);
        let issued = issue(&agent, &host).await;
        let cut = head(&host, &issued);
        let request = request(&cut, |_| approving());
        let replacement = builder()
            .output(output_contract())
            .tool(mutate("write", "replacement", grouped, &calls))
            .build()
            .unwrap();
        assert_eq!(
            failed(&restore(&replacement, &host, request.clone()).await),
            "deferred_target_changed"
        );
        let mut d = ToolDeclaration::new(
            "write",
            json!({"type":"object","additionalProperties":false}),
        );
        d.version = "original".into();
        d.permission = PermissionMode::Ask;
        if grouped {
            d.presentation.group = Some(ToolGroup {
                name: "ops".into(),
                description: "Operations".into(),
            });
        }
        let changed_schema = builder()
            .output(output_contract())
            .tool(counting_tool(d, &calls, true))
            .build()
            .unwrap();
        assert_eq!(
            failed(&restore(&changed_schema, &host, request.clone()).await),
            "deferred_target_changed"
        );
        host.checkpoints()
            .set_deferred_incarnation("replaced-resource");
        assert_eq!(
            failed(&restore(&agent, &host, request.clone()).await),
            "deferred_target_changed"
        );
        host.checkpoints()
            .set_deferred_incarnation("fixture:owlagent.agent:tool/native/write");
        let more = builder()
            .output(output_contract())
            .tool(mutate("write", "original", grouped, &calls))
            .tool(mutate("extra", "extra", grouped, &calls))
            .build()
            .unwrap();
        assert_eq!(
            restore(&more, &host, request).await.output.as_deref(),
            Some("original")
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn review_rule_drift_does_not_reuse_an_open_approval() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut declaration = ToolDeclaration::new("write", json!({"type":"object"}));
    declaration.permission = PermissionMode::Review;
    declaration.version = "fixture".into();
    let agent = |action| {
        let policy = ReviewPolicy {
            rules: BTreeMap::from([(
                "tool/native/write".into(),
                ReviewRule {
                    at_threshold: Some(action),
                    ..ReviewRule::default()
                },
            )]),
            ..ReviewPolicy::default()
        };
        builder()
            .output(output_contract())
            .tool(counting_tool(declaration.clone(), &calls, true))
            .tool_review_policy(policy)
            .build()
            .unwrap()
    };
    let host = TestHost::new(model([
        turn(&[("write", json!({}))], true),
        text(r#"{"risk":"high","reason":null}"#),
    ]))
    .with_execution(Arc::new(TestExecution::default()), false);
    let issued = agent(ReviewAction::Ask)
        .run(input())
        .overrides(overrides())
        .host(fresh(&host).with_model_reviewer(ModelToolReviewer::default()))
        .await
        .unwrap();
    assert_eq!(issued.outcome.disposition(), &RunDisposition::Suspended);
    let cut = head(&host, &issued);
    let result = agent(ReviewAction::Deny)
        .resume(request(&cut, |_| approving()))
        .overrides(overrides())
        .host(successor(&host, &cut).with_model_reviewer(ModelToolReviewer::default()))
        .await
        .unwrap();
    assert_eq!(failed(&result), "deferred_target_changed");
    assert_eq!(head(&host, &issued).cut_id(), cut.cut_id());
    assert_eq!(host.checkpoints().deferred_claims(), 0);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn approval_compares_object_digest_without_reading_revoked_payload() {
    let (inspect, export, tool, arguments) = super::objects::approval_export().await;
    let uri = arguments["field"].as_str().unwrap().to_owned();
    let agent = builder()
        .output(output_contract())
        .tool(tool)
        .build()
        .unwrap();
    let execution = Arc::new(TestExecution::default());
    let host = TestHost::new(model([turn(&[("store", arguments)], true)]))
        .with_execution(execution.clone(), false);
    let issued = agent
        .run(input())
        .overrides(overrides())
        .host(fresh(&host).with_tool_object_export(export.clone()))
        .await
        .unwrap();
    assert_eq!(issued.outcome.disposition(), &RunDisposition::Suspended);
    assert_eq!(inspect(true), (0, 0));
    let cut = head(&host, &issued);
    let public = serde_json::to_string(issued.deferred.as_ref().unwrap()).unwrap();
    let private = serde_json::to_string(cut.as_ref()).unwrap();
    for marker in ["catalog_id", "private-attached-object.txt", &uri] {
        assert!(
            !public.contains(marker),
            "public request disclosed {marker}"
        );
        assert!(
            private.contains(marker),
            "cut lost object evidence {marker}"
        );
    }
    let resume = || {
        agent
            .resume(request(&cut, |_| approving()))
            .overrides(overrides())
            .host(successor(&host, &cut).with_tool_object_export(export.clone()))
    };
    assert_eq!(failed(&resume().await.unwrap()), "deferred_objects_changed");
    assert_eq!(head(&host, &issued).cut_id(), cut.cut_id());
    assert_eq!(host.checkpoints().deferred_claims(), 0);
    assert_eq!(execution.events(), []);
    assert_eq!(inspect(false), (0, 0));
    execution.fault_gate(GateFault::Pause);
    let revoke = async {
        execution.wait_for_gate().await;
        host.checkpoints().revoke_deferred_decisions(true);
        execution.resume_gate();
    };
    let (result, ()) = tokio::join!(resume(), revoke);
    assert_eq!(result.unwrap().output.as_deref(), Some("original"));
    assert_eq!(host.checkpoints().deferred_claims(), 1);
    assert_eq!(inspect(false), (0, 0));
}

#[tokio::test]
async fn a_typed_tool_attachment_does_not_grant_model_disclosure() {
    let mut profile = owlagent_model::testing::fixture_profile();
    profile.capabilities.provider_file = owlagent_model::Support::Yes;
    profile.capabilities.document_mime = Some(BTreeSet::from(["application/pdf".into()]));
    let file = Content::ProviderFile {
        origin: profile.route.origin.clone(),
        file_id: "tool-fixture-file".into(),
        media_type: Some("application/pdf".into()),
        display_name: None,
    };
    let agent = builder()
        .output(OutputContract::text())
        .tool(Tool::raw_standalone(
            ToolDeclaration::new("find_file", json!({"type":"object"})),
            Ok::<_, SafeFailure>,
            None,
            |_: Value, _| Box::pin(async { Ok(()) }),
            move |()| Ok(vec![file.clone()]),
        ))
        .build()
        .unwrap();
    for allow in [false, true] {
        let model = Arc::new(
            ScriptedModel::from_steps([turn(&[("find_file", json!({}))], false), text("done")])
                .with_profile(profile.clone()),
        );
        let host =
            TestHost::new(model.clone()).with_execution(Arc::new(TestExecution::default()), false);
        let route = profile.route.clone();
        let bindings = host.bindings().0;
        let bindings = if allow {
            bindings.with_provider_file_authorizer(Arc::new(move |actual, id, mime| {
                *actual == route && id == "tool-fixture-file" && mime == "application/pdf"
            }))
        } else {
            bindings
        };
        let result = agent.run(input()).host(bindings).await.unwrap();
        if allow {
            assert_eq!(result.output.as_deref(), Some("done"));
            assert_eq!(model.received().len(), 2);
        } else {
            assert_eq!(failed(&result), "provider_file_not_authorized");
            assert_eq!(model.received().len(), 1);
        }
    }
}

#[tokio::test]
async fn resumed_generation_uses_current_provider_file_authority() {
    let mut profile = owlagent_model::testing::fixture_profile();
    profile.capabilities.provider_file = owlagent_model::Support::Yes;
    profile.capabilities.document_mime = Some(BTreeSet::from(["application/pdf".into()]));
    let file = Content::ProviderFile {
        origin: profile.route.origin.clone(),
        file_id: "authorized-fixture-file".into(),
        media_type: Some("application/pdf".into()),
        display_name: None,
    };
    let agent = builder()
        .output(OutputContract::text())
        .tool(registered_external("external"))
        .build()
        .unwrap();
    for allow_on_restore in [false, true] {
        let model = Arc::new(
            ScriptedModel::from_steps([turn(&[("external", json!({}))], false), text("done")])
                .with_profile(profile.clone()),
        );
        let host = TestHost::new(model.clone());
        let mut request_input = input();
        request_input.content.push(file.clone());
        let identity = profile.route.clone();
        let issued = agent
            .run(request_input)
            .overrides(overrides())
            .host(
                fresh(&host).with_provider_file_authorizer(Arc::new(move |route, id, mime| {
                    *route == identity
                        && id == "authorized-fixture-file"
                        && mime == "application/pdf"
                })),
            )
            .await
            .unwrap();
        assert_eq!(issued.outcome.disposition(), &RunDisposition::Suspended);
        assert_eq!(model.received().len(), 1);
        let cut = head(&host, &issued);
        let feedback = request(&cut, |_| external_result(json!({"receipt":"later"})));
        let decisions = Arc::new(AtomicUsize::new(0));
        let authorize = {
            let decisions = decisions.clone();
            Arc::new(
                move |_: &owlagent_model::ModelRoute, id: &str, mime: &str| {
                    assert_eq!((id, mime), ("authorized-fixture-file", "application/pdf"));
                    decisions.fetch_add(1, Ordering::SeqCst);
                    allow_on_restore
                },
            )
        };
        let restored = agent
            .resume(feedback)
            .overrides(overrides())
            .host(successor(&host, &cut).with_provider_file_authorizer(authorize))
            .await
            .unwrap();
        assert_ne!(decisions.load(Ordering::SeqCst), 0);
        if allow_on_restore {
            assert_eq!(restored.output.as_deref(), Some("done"));
            assert_eq!(model.received().len(), 2);
        } else {
            assert_eq!(failed(&restored), "provider_file_not_authorized");
            assert_eq!(model.received().len(), 1);
        }
    }
}

#[tokio::test]
async fn expired_resolved_feedback_is_rejected_cancel_and_external_can_close() {
    let calls = Arc::new(AtomicUsize::new(0));
    let agent = builder()
        .output(output_contract())
        .tool(mutate("write", "fixture", false, &calls))
        .tool(registered_external("external"))
        .build()
        .unwrap();
    let execution = Arc::new(TestExecution::default());
    let host = TestHost::new(model([turn(
        &[("write", json!({})), ("external", json!({}))],
        true,
    )]))
    .with_execution(execution.clone(), false);
    let issued = issue(&agent, &host).await;
    let cut = head(&host, &issued);
    let expiry = cut.state().deferred.as_ref().unwrap().targets[0]
        .request
        .expires_at;
    host.checkpoints().set_deferred_time(expiry);
    let submit = |approval: DeferredFeedback| {
        request(&cut, |target| {
            if target.ends_with("/write") {
                approval.clone()
            } else {
                external_result(json!({"receipt":"later"}))
            }
        })
    };
    assert_eq!(
        failed(
            &restore(
                &agent,
                &host,
                submit(DeferredFeedback::Approval(ApprovalDecision::Deny))
            )
            .await
        ),
        "deferred_feedback_expired"
    );
    assert_eq!(
        failed(&restore(&agent, &host, submit(approving())).await),
        "deferred_feedback_expired"
    );
    let result = restore(&agent, &host, submit(DeferredFeedback::Cancelled)).await;
    assert_eq!(result.output.as_deref(), Some("original"));
    assert!(matches!(
        disposition(&reply_group(&result, 0)[0]),
        CallDisposition::Denied { .. }
    ));
    assert_eq!(
        disposition(&reply_group(&result, 0)[1]),
        &CallDisposition::Returned
    );
    assert_eq!(execution.events(), []);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn claim_does_not_waive_permit_time_revocation_or_expiry() {
    for expire in [false, true] {
        let calls = Arc::new(AtomicUsize::new(0));
        let agent = mutate_agent(&calls);
        let execution = Arc::new(TestExecution::default());
        let host = TestHost::new(model([turn(&[("write", json!({}))], true)]))
            .with_execution(execution.clone(), false);
        let issued = issue(&agent, &host).await;
        let cut = head(&host, &issued);
        execution.fault_gate(GateFault::Pause);
        let coordinate = async {
            execution.wait_for_gate().await;
            assert_eq!(host.checkpoints().deferred_claims(), 1);
            if expire {
                let expiry = cut.state().deferred.as_ref().unwrap().targets[0]
                    .request
                    .expires_at;
                host.checkpoints()
                    .set_deferred_time(expiry + Duration::seconds(1));
            } else {
                host.checkpoints().revoke_deferred_decisions(true);
            }
            execution.resume_gate();
        };
        let (result, ()) = tokio::join!(
            restore(&agent, &host, request(&cut, |_| approving())),
            coordinate
        );
        let replies = reply_group(&result, 0);
        assert!(!matches!(
            disposition(&replies[0]),
            CallDisposition::Returned
        ));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test(start_paused = true)]
#[expect(
    clippy::too_many_lines,
    reason = "compare the same original batch with and without correction"
)]
async fn mixed_batch_settles_retained_proxy_external_question_and_outputs_in_original_order() {
    for correction in [false, true] {
        let calls = Arc::new(AtomicUsize::new(0));
        let execution = Arc::new(TestExecution::default());
        let mut retained = ToolDeclaration::new("retained", json!({"type":"object"}));
        retained.transferable = true;
        retained.release_after = Some(StdDuration::from_secs(1));
        let pending = Tool::raw_standalone(
            retained,
            Ok::<Value, _>,
            None,
            |_, cancellation| {
                Box::pin(async move {
                    cancellation.cancelled().await;
                    Ok(())
                })
            },
            |()| Ok(vec![]),
        );
        let mut dynamic = ToolDeclaration::new("dynamic", json!({"type":"object"}));
        dynamic.version = "fixture".into();
        let agent = builder()
            .output(output_contract())
            .tool(counting_tool(
                ToolDeclaration::new("completed", json!({"type":"object"})),
                &calls,
                true,
            ))
            .tool(pending)
            .tool(mutate("write", "fixture", true, &calls))
            .tool(
                counting_tool(dynamic, &calls, true)
                    .defer_when(|_| DeferWhen::External(result_contract())),
            )
            .tool(counting_tool(
                ToolDeclaration::new("bad", json!({"type":"object"})),
                &calls,
                false,
            ))
            .capability_arc(Arc::new(UserInteractionCapability::new()))
            .capability_arc(Arc::new(client(ExternalDelivery::Blocking)))
            .tool_override(
                "tool/front/client",
                ToolOverride {
                    defer: None,
                    presentation: Some(ToolPresentation {
                        group: Some(ToolGroup {
                            name: "ops".into(),
                            description: "Operations".into(),
                        }),
                        ..Default::default()
                    }),
                },
            )
            .build()
            .unwrap();
        let mut calls_in_turn = vec![
            ("completed", json!({})),
            ("retained", json!({})),
            (
                "call_tool",
                json!({"group":"ops","name":"write","arguments":{}}),
            ),
            ("dynamic", json!({})),
            ("ask_user_question", question()),
            (
                "call_tool",
                json!({"group":"ops","name":"client","arguments":{}}),
            ),
        ];
        if correction {
            calls_in_turn.push(("bad", json!({})));
        }
        let mut turns = vec![turn(&calls_in_turn, true)];
        if correction {
            turns.push(output_turn("next-model"));
        }
        let host = TestHost::new(model(turns)).with_execution(execution.clone(), true);
        let issued = issue(&agent, &host).await;
        let cut = head(&host, &issued);
        let Some(FrontierEvidence::PendingBatch {
            pending_slots,
            completed_replies,
            ..
        }) = &cut.state().history_evidence
        else {
            panic!("pending batch");
        };
        assert_eq!(
            pending_slots
                .iter()
                .filter(|slot| slot.kind == PendingSlotKind::AwaitingOutput)
                .count(),
            2
        );
        assert_eq!(completed_replies.len(), if correction { 3 } else { 2 });
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let result = restore(
            &agent,
            &host,
            request(&cut, |target| {
                if target.ends_with("/write") {
                    approving()
                } else if target.ends_with("/ask_user_question") {
                    answer()
                } else {
                    external_result(json!({"receipt":"external-result"}))
                }
            }),
        )
        .await;
        assert_eq!(
            result.output.as_deref(),
            Some(if correction { "next-model" } else { "original" }),
            "{:?}",
            result.outcome.disposition()
        );
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        let replies = reply_group(&result, 0);
        assert!(matches!(
            disposition(&replies[1]),
            CallDisposition::Retained { .. }
        ));
        for reply in &replies[2..6] {
            assert_eq!(disposition(reply), &CallDisposition::Returned);
        }
        if correction {
            assert!(matches!(
                &replies[6],
                RequestPart::RetryPrompt { call: Some(_), .. }
            ));
            assert_eq!(
                disposition(&replies[7]),
                &CallDisposition::Output(OutputSettlement::Suppressed)
            );
            assert_eq!(
                disposition(&replies[8]),
                &CallDisposition::Output(OutputSettlement::Suppressed)
            );
            assert_eq!(
                head(&host, &result).state().tool_corrections["target:tool/native/bad"],
                1
            );
        } else {
            assert_eq!(
                disposition(&replies[6]),
                &CallDisposition::Output(OutputSettlement::Selected)
            );
            assert_eq!(
                disposition(&replies[7]),
                &CallDisposition::Output(OutputSettlement::Unused)
            );
        }
        assert_eq!(
            host.evidence().admissions.len(),
            if correction { 2 } else { 1 }
        );
        assert!(result.deferred.is_none());
        execution
            .close(tokio::time::Instant::now().into_std() + StdDuration::from_secs(1))
            .await;
    }
}

pub(super) fn roundtrip(cut: &CheckpointCandidate) -> Arc<CheckpointCandidate> {
    let value = serde_json::to_value(cut).unwrap();
    let decoded: CheckpointCandidate =
        serde_json::from_slice(&serde_json::to_vec(cut).unwrap()).unwrap();
    let serialized = serde_json::to_value(&decoded).unwrap();
    assert_eq!(value, serialized);
    assert!(
        &decoded == cut,
        "checkpoint changed after roundtrip: {:?}",
        cut.kind()
    );
    Arc::new(decoded)
}

fn check_history(cut: &CheckpointCandidate) {
    validate_history(
        &cut.state().history.scope,
        &cut.state().history,
        &cut.state().retired.iter().cloned().collect(),
        cut.state().history_evidence.as_ref(),
    )
    .unwrap();
}

#[tokio::test]
async fn cold_takeover_of_accepted_batch_keeps_completed_siblings_and_original_claim() {
    let calls = Arc::new(AtomicUsize::new(0));
    let completed = Arc::new(AtomicUsize::new(0));
    let agent = builder()
        .output(output_contract())
        .tool(mutate("write", "fixture", false, &calls))
        .tool(counting_tool(
            ToolDeclaration::new("done", json!({"type":"object"})),
            &completed,
            true,
        ))
        .build()
        .unwrap();
    let host = TestHost::new(model([turn(
        &[("done", json!({})), ("write", json!({}))],
        true,
    )]))
    .with_execution(Arc::new(TestExecution::default()), false);
    let issued = issue(&agent, &host).await;
    let open = head(&host, &issued);
    host.checkpoints()
        .fault_next(BoundaryKind::BeforeEffect, CutFault::Unknown);
    let blocked = restore(&agent, &host, request(&open, |_| approving())).await;
    assert_ne!(failed(&blocked), "");
    let accepted = roundtrip(&head(&host, &issued));
    check_history(&accepted);
    assert_eq!(accepted.kind(), BoundaryKind::Waiting);
    assert_ne!(accepted.cut_id(), open.cut_id());
    assert_eq!(completed.load(Ordering::SeqCst), 1);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let result = restore(&agent, &host, RestoreRequest::new(accepted)).await;
    assert_eq!(result.output.as_deref(), Some("original"));
    assert_eq!(completed.load(Ordering::SeqCst), 1);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(host.checkpoints().deferred_claims(), 1);
}

#[tokio::test]
async fn cold_takeover_of_original_effect_never_consumes_feedback_or_redispatches() {
    let calls = Arc::new(AtomicUsize::new(0));
    let agent = mutate_agent(&calls);
    let execution = Arc::new(TestExecution::default());
    let host = TestHost::new(model([turn(
        &[("write", json!({"secret":"very-private-operand"}))],
        true,
    )]))
    .with_execution(execution.clone(), false);
    let issued = issue(&agent, &host).await;
    assert!(
        !serde_json::to_string(issued.deferred.as_ref().unwrap())
            .unwrap()
            .contains("very-private-operand")
    );
    let cut = roundtrip(&head(&host, &issued));
    let operation = cut.state().deferred.as_ref().unwrap().targets[0]
        .request
        .request_id
        .clone();
    let req = request(&cut, |_| approving());
    host.checkpoints()
        .set_replay_eligibility(operation.clone(), ReplayEligibility::Unknown);
    assert_eq!(
        failed(&restore(&agent, &host, req.clone()).await),
        "deferred_replay_unproven"
    );
    let mut missing = serde_json::to_value(cut.as_ref()).unwrap();
    missing["state"].as_object_mut().unwrap().remove("deferred");
    assert!(serde_json::from_value::<CheckpointCandidate>(missing).is_err());
    host.checkpoints()
        .set_replay_eligibility(operation, ReplayEligibility::Eligible);
    execution.fault_gate(GateFault::Pause);
    let coordinate = async {
        execution.wait_for_gate().await;
        let in_flight = roundtrip(&host.checkpoints().head(&cut.state().history.scope).unwrap());
        assert!(matches!(
            in_flight.state().frontier,
            Frontier::BeforeEffect { .. }
        ));
        let intent = exact_intent(&in_flight);
        let cold = restore(&agent, &host, RestoreRequest::new(in_flight)).await;
        assert_eq!(failed(&cold), "deferred_original_effect_unknown");
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        execution.resume_gate();
        (cold, intent)
    };
    let (_, (cold, intent)) = tokio::join!(restore(&agent, &host, req), coordinate);
    let terminal = roundtrip(&head(&host, &cold));
    assert_eq!(terminal.kind(), BoundaryKind::Terminal);
    record_original(
        &execution,
        &intent,
        original_reply(&intent, CallDisposition::Returned),
    )
    .await;
    let recovered = restore(&agent, &host, RestoreRequest::new(terminal)).await;
    assert_eq!(recovered.output.as_deref(), Some("original"));
    check_history(&head(&host, &recovered));
    validate_history(
        &recovered.public_history.scope,
        &recovered.public_history,
        &BTreeSet::new(),
        None,
    )
    .unwrap();
    assert!(recovered.deferred.is_none());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(host.checkpoints().deferred_claims(), 1);
    for cut in host.checkpoints().retained() {
        check_history(&roundtrip(&cut));
    }
    validate_history(
        &cold.public_history.scope,
        &cold.public_history,
        &BTreeSet::new(),
        None,
    )
    .unwrap();
    assert!(cold.deferred.is_none());
    assert!(
        !serde_json::to_string(&cold.public_history)
            .unwrap()
            .contains("very-private-operand")
    );
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "exercise activation, override, and dispatch requirements together"
)]
async fn capabilities_require_explicit_bindings_and_validate_questions_before_suspension() {
    let mut permissions = ToolPermissions::default();
    permissions
        .rules
        .insert("tool/front/client".into(), PermissionMode::Ask);
    let host = TestHost::new(model([])).with_execution(Arc::new(TestExecution::default()), false);
    let agent = builder()
        .output(output_contract())
        .capability_arc(Arc::new(client(ExternalDelivery::Blocking)))
        .tool_permissions(permissions)
        .build()
        .unwrap();
    assert_eq!(
        failed(
            &agent
                .run(input())
                .overrides(overrides())
                .host(fresh(&host))
                .await
                .unwrap()
        ),
        "external_tool_permission_unsupported"
    );
    let host = TestHost::new(model([output_turn("cleared")]))
        .with_execution(Arc::new(TestExecution::default()), false);
    let with_attachment = |value: ClientToolsInput| {
        fresh(&host).with_erased_capability_input(ClientToolsCapability::owner(), value)
    };
    let result = agent
        .run(input())
        .overrides(overrides())
        .host(with_attachment(ClientToolsInput(vec![])))
        .await
        .unwrap();
    assert_eq!(result.output.as_deref(), Some("cleared"));
    let disabled = builder().output(output_contract()).build().unwrap();
    assert_eq!(
        failed(
            &disabled
                .run(input())
                .overrides(overrides())
                .host(with_attachment(ClientToolsInput(vec![])))
                .await
                .unwrap()
        ),
        "client_tools_unbound"
    );
    let fixed = builder()
        .output(output_contract())
        .capability_arc(Arc::new(ClientToolsCapability::new(vec![], false, |_| {
            None
        })))
        .build()
        .unwrap();
    assert_eq!(
        failed(
            &fixed
                .run(input())
                .overrides(overrides())
                .host(with_attachment(ClientToolsInput(vec![])))
                .await
                .unwrap()
        ),
        "client_tools_override_denied"
    );
    let wrong_type = fresh(&host)
        .with_erased_capability_input(ClientToolsCapability::owner(), "not-declarations");
    assert_eq!(
        failed(
            &agent
                .run(input())
                .overrides(overrides())
                .host(wrong_type)
                .await
                .unwrap()
        ),
        "client_tools_input_invalid"
    );
    let async_tools = builder()
        .output(output_contract())
        .capability_arc(Arc::new(UserInteractionCapability::new()))
        .build()
        .unwrap();
    assert_eq!(
        failed(
            &async_tools
                .run(input())
                .overrides(overrides())
                .host(fresh(&host))
                .await
                .unwrap()
        ),
        "external_execution_binding_required"
    );
    let inline = fresh(&host).replace_host_configuration(HostConfiguration {
        mode: RunMode::InlineChild,
        ..host_config()
    });
    assert_eq!(
        failed(
            &disabled
                .run(input())
                .overrides(overrides())
                .host(inline)
                .await
                .unwrap()
        ),
        "deferred_tools_unsupported"
    );
    let model = model([
        turn(
            &[(
                "ask_user_question",
                json!({"question":" ? ","options":["same", " same "]}),
            )],
            true,
        ),
        output_turn("corrected"),
    ]);
    let host = TestHost::new(model).with_execution(Arc::new(TestExecution::default()), true);
    let result = async_tools
        .run(input())
        .overrides(overrides())
        .host(fresh(&host))
        .await
        .unwrap();
    assert_eq!(result.output.as_deref(), Some("corrected"));
    assert!(matches!(
        &reply_group(&result, 0)[0],
        RequestPart::RetryPrompt { call: Some(_), .. }
    ));
    assert!(result.deferred.is_none());
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "the same external receipt is forked before and after terminal Host proof"
)]
async fn asynchronous_external_admission_survives_close_and_answer_cancel_arbitrate_once() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut barrier = ToolDeclaration::new("barrier", json!({"type":"object"}));
    barrier.ordering = OrderingPolicy::Barrier;
    let agent = builder()
        .output(output_contract())
        .capability_arc(Arc::new(UserInteractionCapability::new()))
        .tool(counting_tool(barrier, &calls, true))
        .build()
        .unwrap();
    let execution = Arc::new(TestExecution::default());
    execution.fault_admit(AdmitFault::LoseAcknowledgement);
    let host = TestHost::new(model([turn(
        &[
            ("ask_user_question_async", question()),
            ("barrier", json!({})),
        ],
        true,
    )]))
    .with_execution(execution.clone(), true);
    let result = agent.run(input()).host(fresh(&host)).await.unwrap();
    assert_eq!(result.output.as_deref(), Some("original"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(result.deferred.is_none());
    let replies = reply_group(&result, 0);
    let CallDisposition::Retained { execution_id } = disposition(&replies[0]) else {
        panic!("external receipt");
    };
    let control = ExecutionControl {
        caller: result.outcome.identity().clone(),
        execution: execution_id.clone(),
    };
    assert_eq!(
        execution
            .events()
            .iter()
            .filter(|event| **event == ExecutionEvent::AdmitExternal)
            .count(),
        1
    );
    assert!(
        execution
            .events()
            .contains(&ExecutionEvent::ReconcileExternal)
    );
    assert_eq!(
        execution
            .close(tokio::time::Instant::now().into_std())
            .await,
        CloseStatus::Closed
    );
    assert_eq!(
        execution.inspect(&control).await.unwrap(),
        ExecutionStatus::Queued
    );
    let cut = head(&host, &result);
    let external = cut
        .state()
        .execution
        .entries
        .iter()
        .find(|entry| matches!(entry.admission.owner, EffectOwner::External { .. }))
        .unwrap();
    assert_eq!(external.execution.as_ref(), Some(execution_id));
    let target = ForkTarget::allocate();
    let selection = host.initial_checkpoint_selection(&target.scope).unwrap();
    let pending = cut
        .fork(
            &target,
            &selection,
            ForkStores {
                source: None,
                target: None,
                rebind_namespace: None,
                verify_external_settlement: None,
            },
            std::time::Instant::now() + StdDuration::from_secs(5),
        )
        .await;
    assert_eq!(pending.err().unwrap().code, "checkpoint_fork_invalid");
    let DeferredFeedback::External(answer) = answer() else {
        unreachable!()
    };
    let rendezvous = Arc::new(tokio::sync::Barrier::new(2));
    let response = tokio::task::spawn_blocking({
        let runtime = tokio::runtime::Handle::current();
        let (execution, control, answer, rendezvous) = (
            execution.clone(),
            control.clone(),
            answer.clone(),
            rendezvous.clone(),
        );
        move || {
            runtime.block_on(rendezvous.wait());
            execution.answer_external(&control, answer).unwrap()
        }
    });
    rendezvous.wait().await;
    let cancelled = execution.cancel(&control).await.unwrap();
    let won = response.await.unwrap();
    assert_eq!(won, cancelled);
    assert!(matches!(
        won,
        ExecutionStatus::Succeeded | ExecutionStatus::Cancelled
    ));
    assert_eq!(execution.answer_external(&control, answer).unwrap(), won);
    let saved = execution.result(&control).await.unwrap();
    assert_eq!(execution.result(&control).await.unwrap(), saved);
    assert_eq!(
        matches!(saved, RetainedResult::Ready(_)),
        won == ExecutionStatus::Succeeded
    );
    assert_eq!(reply_group(&result, 0), replies);
    let verify = |admission: &owlagent_harness::tools::AdmissionKey,
                  operation: &owlagent_core::OperationId,
                  execution: &owlagent_core::ExecutionId| {
        assert_eq!(admission, &external.admission);
        assert_eq!(operation, &external.operations[0].operation);
        assert_eq!(execution, execution_id);
        Some(if won == ExecutionStatus::Cancelled {
            ExternalSettlement::Cancelled
        } else {
            ExternalSettlement::Answered
        })
    };
    let closed = cut
        .fork(
            &target,
            &selection,
            ForkStores {
                source: None,
                target: None,
                rebind_namespace: None,
                verify_external_settlement: Some(&verify),
            },
            std::time::Instant::now() + StdDuration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(
        closed.state().execution,
        owlagent_harness::tools::ExecutionState::default()
    );
}

struct Probe {
    id: CapabilityId,
    counts: Arc<[AtomicUsize; 5]>,
}

impl Capability for Probe {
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
impl owlagent_harness::capability::BoundCapability for Probe {
    fn on_run_enter<'a>(&'a self, _: AgentContext<'a>) -> BoxFuture<'a, Result<(), SafeFailure>> {
        self.counts[0].fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    }
    fn wrap_step<'a>(
        &'a self,
        c: owlagent_harness::capability::Call<'a, owlagent_harness::capability::StepDraft>,
    ) -> owlagent_harness::capability::HookFuture<'a> {
        Box::pin(async move {
            self.counts[1].fetch_add(1, Ordering::SeqCst);
            let result = c.proceed().await;
            self.counts[3].fetch_add(1, Ordering::SeqCst);
            result
        })
    }
    fn toolsets(
        self: std::sync::Arc<Self>,
    ) -> Vec<std::sync::Arc<dyn owlagent_harness::tools::BoundToolset>> {
        vec![self]
    }
    fn observe<'a>(
        &'a self,
        _: owlagent_harness::capability::RunView<'a>,
        fact: &'a owlagent_harness::capability::RunFact,
    ) -> owlagent_harness::capability::HookFuture<'a, ()> {
        if !matches!(
            fact,
            owlagent_harness::capability::RunFact::AttemptStarted(_)
        ) {
            return Box::pin(async { Ok(()) });
        }
        self.counts[4].fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    }
}
impl owlagent_harness::tools::BoundToolset for Probe {
    fn id(&self) -> &'static str {
        "Probe"
    }
    fn prepare<'a>(
        &'a self,
        _: owlagent_harness::capability::RunView<'a>,
    ) -> owlagent_harness::capability::HookFuture<'a, owlagent_harness::tools::Toolset> {
        self.counts[2].fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(Toolset::default()) })
    }
}

#[tokio::test]
async fn settlement_only_restore_enters_one_step_and_emits_no_primary_attempt() {
    let counts = Arc::new(std::array::from_fn(|_| AtomicUsize::new(0)));
    let calls = Arc::new(AtomicUsize::new(0));
    let agent = builder()
        .output(output_contract())
        .tool(mutate("write", "fixture", false, &calls))
        .capability_arc(Arc::new(Probe {
            id: CapabilityId::new("fixture.lifecycle"),
            counts: counts.clone(),
        }))
        .build()
        .unwrap();
    let host = TestHost::new(model([turn(&[("write", json!({}))], true)]))
        .with_execution(Arc::new(TestExecution::default()), false);
    let issued = issue(&agent, &host).await;
    let cut = head(&host, &issued);
    for count in counts.iter() {
        assert_eq!(count.swap(0, Ordering::SeqCst), 1);
    }
    let mut stream = agent
        .resume(request(&cut, |_| approving()))
        .overrides(overrides())
        .host(successor(&host, &cut))
        .stream();
    let mut starts = 0;
    while let Some(event) = stream.next().await {
        match event {
            RunEvent::Observation {
                observation: RunObservation::RunStarted,
                ..
            } => starts += 1,
            RunEvent::Observation {
                observation: RunObservation::ModelRequest { .. },
                ..
            } => panic!("settlement invokes no model"),
            RunEvent::Result(event) => {
                assert_eq!(event.result.output.as_deref(), Some("original"));
            }
            RunEvent::Observation { .. } => (),
        }
    }
    assert_eq!(starts, 1);
    assert_eq!(
        counts.each_ref().map(|count| count.load(Ordering::SeqCst)),
        [1, 1, 1, 1, 0]
    );
}

#[tokio::test]
async fn approval_never_turns_a_dynamic_external_route_into_a_local_dispatch() {
    for permission in [PermissionMode::Ask, PermissionMode::Review] {
        let calls = Arc::new(AtomicUsize::new(0));
        let mut declaration = ToolDeclaration::new("write", json!({"type":"object"}));
        declaration.version = "fixture".into();
        declaration.permission = permission;
        let agent = builder()
            .output(output_contract())
            .tool(
                counting_tool(declaration, &calls, true)
                    .defer_when(|_| DeferWhen::External(result_contract())),
            )
            .tool_review_policy(ReviewPolicy {
                at_threshold: ReviewAction::Ask,
                ..ReviewPolicy::default()
            })
            .build()
            .unwrap();
        let execution = Arc::new(TestExecution::default());
        let host = TestHost::new(model([
            turn(&[("write", json!({}))], true),
            text(r#"{"risk":"high","reason":null}"#),
        ]))
        .with_execution(execution.clone(), false);
        let issued = agent
            .run(input())
            .overrides(overrides())
            .host(fresh(&host).with_model_reviewer(ModelToolReviewer::default()))
            .await
            .unwrap();
        assert_eq!(issued.outcome.disposition(), &RunDisposition::Suspended);
        let cut = head(&host, &issued);
        let result = agent
            .resume(request(&cut, |_| approving()))
            .overrides(overrides())
            .host(successor(&host, &cut).with_model_reviewer(ModelToolReviewer::default()))
            .await
            .unwrap();
        assert_eq!(
            disposition(&reply_group(&result, 0)[0]),
            &CallDisposition::Denied {
                reason: "approval_requires_external_result".into()
            }
        );
        assert!(result.deferred.is_none());
        assert_eq!(execution.events(), []);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn overrides_cannot_move_the_operation_to_another_resource_or_bypass_its_review() {
    for permission in [PermissionMode::Ask, PermissionMode::Review] {
        let calls = Arc::new(AtomicUsize::new(0));
        let mut declaration = ToolDeclaration::new("write", json!({"type":"object"}));
        declaration.version = "fixture".into();
        declaration.permission = permission;
        let agent = builder()
            .output(output_contract())
            .tool(counting_tool(declaration, &calls, true).defer_when(|_| DeferWhen::Ask))
            .build()
            .unwrap();
        let execution = Arc::new(TestExecution::default());
        let host = TestHost::new(model([
            turn(&[("write", json!({"path":"low-risk"}))], true),
            text(r#"{"risk":"low","reason":null}"#),
        ]))
        .with_execution(execution.clone(), false);
        let expected = if permission == PermissionMode::Ask {
            host.checkpoints().bind_deferred_incarnation_to("path");
            "deferred_target_changed"
        } else {
            "deferred_approval_scope_changed"
        };
        let issued = agent
            .run(input())
            .overrides(overrides())
            .host(fresh(&host).with_model_reviewer(ModelToolReviewer::default()))
            .await
            .unwrap();
        assert_eq!(issued.outcome.disposition(), &RunDisposition::Suspended);
        let cut = head(&host, &issued);
        let result = agent
            .resume(request(&cut, |_| {
                DeferredFeedback::Approval(ApprovalDecision::Approve {
                    authorized_override: Some(json!({"path":"high-risk"})),
                    decision_ref: "host-authorized-override".into(),
                })
            }))
            .overrides(overrides())
            .host(successor(&host, &cut).with_model_reviewer(ModelToolReviewer::default()))
            .await
            .unwrap();
        assert_eq!(failed(&result), expected);
        assert_eq!(head(&host, &issued).cut_id(), cut.cut_id());
        assert_eq!(host.checkpoints().deferred_claims(), 0);
        assert_eq!(execution.events(), []);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn typed_approval_includes_effective_defaults_and_bad_input_corrects_without_suspending() {
    #[derive(serde::Deserialize, serde::Serialize)]
    struct Arguments {
        #[serde(default)]
        extra: bool,
    }
    for good in [false, true] {
        let mut declaration = ToolDeclaration::new("write", json!({"type":"object"}));
        declaration.version = "typed".into();
        declaration.permission = PermissionMode::Ask;
        let tool = Tool::raw_standalone(
            declaration,
            |value| serde_json::from_value::<Arguments>(value).map_err(|_| failure("decode")),
            None,
            |args, _| {
                Box::pin(async move {
                    assert!(!args.extra);
                    Ok(())
                })
            },
            |()| Ok(vec![]),
        );
        let agent = builder()
            .tool(tool)
            .output(output_contract())
            .build()
            .unwrap();
        let arguments = if good {
            json!({})
        } else {
            json!({"extra":"wrong type"})
        };
        let host = TestHost::new(model([
            turn(&[("write", arguments)], true),
            output_turn("corrected"),
        ]))
        .with_execution(Arc::new(TestExecution::default()), false);
        let result = agent
            .run(input())
            .overrides(overrides())
            .host(fresh(&host))
            .await
            .unwrap();
        if good {
            assert_eq!(result.outcome.disposition(), &RunDisposition::Suspended);
            let cut = head(&host, &result);
            assert_eq!(
                restore(&agent, &host, request(&cut, |_| approving()))
                    .await
                    .output
                    .as_deref(),
                Some("original")
            );
        } else {
            assert_eq!(result.output.as_deref(), Some("corrected"));
            assert!(result.deferred.is_none());
            assert!(matches!(
                &reply_group(&result, 0)[0],
                RequestPart::RetryPrompt { .. }
            ));
        }
    }
}

#[tokio::test]
async fn blocking_only_interaction_preserves_multiline_free_text_without_a_runtime() {
    let agent = builder()
        .output(output_contract())
        .capability_arc(Arc::new(UserInteractionCapability::new().with_async(false)))
        .build()
        .unwrap();
    let model = model([turn(
        &[(
            "ask_user_question",
            json!({"question":"A message?","allow_free_form":true}),
        )],
        true,
    )]);
    let host = TestHost::new(model.clone());
    let issued = issue(&agent, &host).await;
    assert!(
        model.received()[0]
            .0
            .tools()
            .iter()
            .all(|tool| tool.name() != "ask_user_question_async")
    );
    let cut = head(&host, &issued);
    let send = |value| {
        request(&cut, |_| {
            DeferredFeedback::External(ExternalResult::Answer(json!({"text":value})))
        })
    };
    assert_eq!(
        failed(&restore(&agent, &host, send(" \n ")).await),
        "external_result_invalid"
    );
    let result = restore(&agent, &host, send(" \nfirst line\n  second  line\n ")).await;
    let replies = reply_group(&result, 0);
    let RequestPart::ToolReturn(reply) = &replies[0] else {
        panic!("expected answer");
    };
    let [Content::Structured { value, .. }] = reply.content.as_slice() else {
        panic!("expected structured answer");
    };
    assert_eq!(value["text"], "first line\n  second  line");
}

#[tokio::test]
async fn stray_feedback_on_an_ordinary_terminal_cut_never_moves_the_usage_writer() {
    let agent = builder().build().unwrap();
    let host = TestHost::new(model([text("first"), text("second")]));
    let first = agent.run(input()).host(fresh(&host)).await.unwrap();
    let cut = head(&host, &first);
    let writers = host.evidence().writers;
    let request = RestoreRequest {
        resume_usage: true,
        input: Some(RunInput {
            key: owlagent_core::InputKey {
                input_id: owlagent_core::InputId::new("follow-up"),
                ..input().key
            },
            ..input()
        }),
        ..RestoreRequest::new(cut.clone())
    };
    let invalid = RestoreRequest {
        deferred: Some(DeferredToolResume {
            scope: first.public_history.scope.clone(),
            response_id: ResponseId::new("unexpected"),
            batch_id: BatchId::new("unexpected"),
            entries: vec![],
        }),
        ..request.clone()
    };
    assert_eq!(
        failed(&restore(&agent, &host, invalid).await),
        "deferred_restore_unsupported"
    );
    assert_eq!(host.evidence().writers, writers);
    let result = restore(&agent, &host, request).await;
    assert_eq!(result.output.as_deref(), Some("second"));
    assert_eq!(
        host.evidence().writers[&cut.usage_snapshot().scope.usage_id],
        result.outcome.identity().run_id
    );
}

#[tokio::test]
async fn a_required_sequential_call_skipped_by_deferred_ordering_cannot_select_output() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut required = ToolDeclaration::new("required", json!({"type":"object"}));
    required.required = true;
    required.ordering = OrderingPolicy::BatchSequential;
    let agent = builder()
        .output(output_contract())
        .tool(mutate("write", "fixture", false, &calls))
        .tool(counting_tool(required, &calls, true))
        .build()
        .unwrap();
    let execution = Arc::new(TestExecution::default());
    let host = TestHost::new(model([turn(
        &[("write", json!({})), ("required", json!({}))],
        true,
    )]))
    .with_execution(execution.clone(), false);
    let result = agent
        .run(input())
        .overrides(overrides())
        .host(fresh(&host))
        .await
        .unwrap();
    assert_eq!(failed(&result), "required_tool_failed");
    assert!(result.output.is_none());
    assert!(result.deferred.is_none());
    assert_eq!(execution.events(), []);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let cut = head(&host, &result);
    assert_eq!(
        cut.state()
            .deferred
            .as_ref()
            .unwrap()
            .stop
            .as_ref()
            .unwrap()
            .code,
        "required_tool_failed"
    );
}

pub(super) fn exact_intent(cut: &CheckpointCandidate) -> EffectIntent {
    let Frontier::BeforeEffect { effect } = &cut.state().frontier else {
        panic!("expected before-effect cut");
    };
    EffectIntent {
        run: owlagent_harness::run::RunIdentity {
            history: cut.state().history.scope.clone(),
            run_id: cut.run_id().clone(),
            principal: "test-host".into(),
        },
        effect: Arc::new(effect.as_ref().clone()),
    }
}

pub(super) async fn record_original(
    execution: &TestExecution,
    intent: &EffectIntent,
    reply: CallReply,
) {
    execution.record(intent, EffectEvidence {
        disposition: EffectDisposition::Terminal {
            outcome: if matches!(&reply, CallReply::Return(part) if part.disposition == CallDisposition::Returned) {
                TerminalEffectOutcome::Succeeded
            } else {
                TerminalEffectOutcome::Failed
            },
        },
        reply: Some(Arc::new(reply)),
    }).await.unwrap();
}

fn original_call(intent: &EffectIntent) -> &CallKey {
    let EffectOwner::Tool { occurrence, .. } = &intent.effect.owner else {
        panic!("expected a local tool");
    };
    &occurrence.call
}

pub(super) fn original_reply(intent: &EffectIntent, disposition: CallDisposition) -> CallReply {
    CallReply::Return(ToolReturnPart {
        call: original_call(intent).clone(),
        disposition,
        content: vec![],
        annotations: BTreeMap::new(),
    })
}

#[tokio::test]
async fn cold_before_waiting_uses_the_issuing_policy_for_an_ordinary_sibling() {
    for retry in [false, true] {
        let calls = Arc::new(AtomicUsize::new(0));
        let mut sibling = ToolDeclaration::new("sibling", json!({"type":"object"}));
        sibling.required = !retry;
        sibling.retry_limit = 0;
        let agent = builder()
            .output(output_contract())
            .tool(mutate("write", "fixture", false, &calls))
            .tool(counting_tool(sibling, &calls, true))
            .build()
            .unwrap();
        let execution = Arc::new(TestExecution::default());
        let host = TestHost::new(model([turn(
            &[("write", json!({})), ("sibling", json!({}))],
            true,
        )]))
        .with_execution(execution.clone(), false);
        execution.fault_gate(GateFault::Pause);
        let coordinate = async {
            execution.wait_for_gate().await;
            let cut = roundtrip(&host.checkpoints().retained().last().unwrap().clone());
            let intent = exact_intent(&cut);
            let reply = if retry {
                CallReply::Retry {
                    call: original_call(&intent).clone(),
                    source: RetryPromptSource::Validator,
                    content: vec![Content::Text("correct".into())],
                    annotations: BTreeMap::new(),
                }
            } else {
                original_reply(
                    &intent,
                    CallDisposition::Failed(failure("required_sibling_failed")),
                )
            };
            record_original(&execution, &intent, reply).await;
            let result = restore(&agent, &host, request(&cut, |_| approving())).await;
            assert_eq!(
                failed(&result),
                if retry {
                    "tool_retry_limit"
                } else {
                    "required_sibling_failed"
                }
            );
            let replies = reply_group(&result, 0);
            assert_eq!(
                disposition(&replies[2]),
                &CallDisposition::Output(OutputSettlement::Suppressed)
            );
            assert_eq!(
                disposition(&replies[3]),
                &CallDisposition::Output(OutputSettlement::Suppressed)
            );
        };
        tokio::select! {
            result = agent.run(input()).overrides(overrides()).host(fresh(&host)) => panic!("issuer finished before the gate: {:?}", result.err()),
            () = coordinate => (),
        }
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
}

fn pending_tool(declaration: ToolDeclaration, release: Arc<tokio::sync::Notify>) -> Tool<()> {
    Tool::raw_standalone(
        declaration,
        Ok::<Value, _>,
        None,
        move |_, cancellation| {
            let release = release.clone();
            Box::pin(async move {
                tokio::select! {
                    () = cancellation.cancelled() => (),
                    () = release.notified() => (),
                }
                Ok(())
            })
        },
        |()| Ok(vec![Content::Text("later result".into())]),
    )
}

fn releasable(name: &str) -> ToolDeclaration {
    let mut declaration = ToolDeclaration::new(name, json!({"type":"object"}));
    declaration.version = "fixture".into();
    declaration.transferable = true;
    declaration.release_after = Some(StdDuration::from_secs(1));
    declaration
}

#[tokio::test(start_paused = true)]
async fn closed_retained_sibling_cannot_hide_lost_supervision_from_resumed_output() {
    for loss in ["unavailable", "before_resume", "during_resume"] {
        let calls = Arc::new(AtomicUsize::new(0));
        let release = Arc::new(tokio::sync::Notify::new());
        let agent = builder()
            .output(output_contract())
            .tool(pending_tool(releasable("retained"), release.clone()))
            .tool(mutate("write", "fixture", false, &calls))
            .build()
            .unwrap();
        let execution = Arc::new(TestExecution::default());
        let host = TestHost::new(model([turn(
            &[("retained", json!({})), ("write", json!({}))],
            true,
        )]))
        .with_execution(execution.clone(), true);
        let issued = issue(&agent, &host).await;
        let cut = head(&host, &issued);
        let original = retained_replies(&cut);
        assert_eq!(original.len(), 1);
        let resume = restore(&agent, &host, request(&cut, |_| approving()));
        let result = match loss {
            "unavailable" => {
                execution.miss_next_result(false);
                resume.await
            }
            "before_resume" => {
                execution.lose_supervision();
                resume.await
            }
            "during_resume" => {
                execution.fault_gate(GateFault::Pause);
                let lose = async {
                    execution.wait_for_gate().await;
                    execution.lose_supervision();
                    execution.resume_gate();
                };
                tokio::join!(resume, lose).0
            }
            _ => unreachable!(),
        };
        assert!(matches!(
            result.outcome.disposition(),
            RunDisposition::Failed(_)
        ));
        assert!(result.output.is_none());
        assert_eq!(
            calls.load(Ordering::SeqCst),
            usize::from(loss == "during_resume")
        );
        let failed = head(&host, &result);
        assert_eq!(retained_replies(&failed), original);
        assert!(
            failed
                .state()
                .execution
                .entries
                .iter()
                .any(|entry| entry.receipt.is_some())
        );
        release.notify_one();
    }
}

fn retained_replies(cut: &CheckpointCandidate) -> Vec<CallReply> {
    match cut.state().history_evidence.as_ref() {
        Some(FrontierEvidence::PendingBatch { completed_replies, .. } | FrontierEvidence::Interrupted { completed_replies, .. }) => completed_replies.iter().filter(|reply| matches!(reply, CallReply::Return(part) if matches!(part.disposition, CallDisposition::Retained { .. }))).cloned().collect(),
        _ => cut.state().history.messages.iter().flat_map(|message| match message {
            owlagent_core::Message::Request(request) => request.parts.as_slice(),
            owlagent_core::Message::Response(_) => &[],
        }).filter_map(|part| match part {
            RequestPart::ToolReturn(part) if matches!(part.disposition, CallDisposition::Retained { .. }) => Some(CallReply::Return(part.clone())),
            _ => None,
        }).collect(),
    }
}

#[tokio::test(start_paused = true)]
async fn an_approved_transferable_call_can_release_a_live_receipt_before_terminal_effect() {
    let release = Arc::new(tokio::sync::Notify::new());
    let mut declaration = releasable("held");
    declaration.permission = PermissionMode::Ask;
    let agent = builder()
        .output(output_contract())
        .tool(pending_tool(declaration, release.clone()))
        .build()
        .unwrap();
    let execution = Arc::new(TestExecution::default());
    let host = TestHost::new(model([turn(&[("held", json!({}))], true)]))
        .with_execution(execution.clone(), true);
    let issued = issue(&agent, &host).await;
    let result = restore(
        &agent,
        &host,
        request(&head(&host, &issued), |_| approving()),
    )
    .await;
    assert_eq!(result.output.as_deref(), Some("original"));
    let replies = reply_group(&result, 0);
    let CallDisposition::Retained { execution_id } = disposition(&replies[0]) else {
        panic!("expected exactly one retained reply");
    };
    assert_eq!(
        replies
            .iter()
            .filter(|reply| matches!(disposition(reply), CallDisposition::Retained { .. }))
            .count(),
        1
    );
    let control = ExecutionControl {
        caller: result.outcome.identity().clone(),
        execution: execution_id.clone(),
    };
    assert!(matches!(
        execution.result(&control).await.unwrap(),
        RetainedResult::Pending(_)
    ));
    release.notify_one();
    assert_eq!(
        execution
            .wait(
                &control,
                tokio::time::Instant::now().into_std() + StdDuration::from_secs(1)
            )
            .await
            .unwrap(),
        ExecutionStatus::Succeeded
    );
    let RetainedResult::Ready(later) = execution.result(&control).await.unwrap() else {
        panic!("expected late result");
    };
    assert!(
        matches!(later.as_ref(), CallReply::Return(part) if part.disposition == CallDisposition::Returned)
    );
    assert_eq!(reply_group(&result, 0), replies);
}

#[tokio::test(start_paused = true)]
async fn ownerless_external_admission_does_not_wait_for_an_existing_thread_barrier() {
    let release = Arc::new(tokio::sync::Notify::new());
    let mut barrier = releasable("barrier");
    barrier.ordering = OrderingPolicy::Barrier;
    let owner = builder()
        .output(output_contract())
        .tool(pending_tool(barrier, release.clone()))
        .build()
        .unwrap();
    let question_agent = builder()
        .output(output_contract())
        .capability_arc(Arc::new(UserInteractionCapability::new()))
        .build()
        .unwrap();
    let execution = Arc::new(TestExecution::default());
    let host = TestHost::new(model([
        turn(&[("barrier", json!({}))], true),
        turn(&[("ask_user_question_async", question())], true),
    ]))
    .with_execution(execution.clone(), true);
    let first = owner.run(input()).host(host.bindings().0).await.unwrap();
    let CallDisposition::Retained { execution_id } =
        disposition(&reply_group(&first, 0)[0]).clone()
    else {
        panic!("expected retained barrier");
    };
    let control = ExecutionControl {
        caller: first.outcome.identity().clone(),
        execution: execution_id,
    };
    let external = tokio::time::timeout(
        StdDuration::from_secs(1),
        question_agent
            .run(input())
            .host(host.thread_bindings(&first.public_history.scope).0),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(external.output.as_deref(), Some("original"));
    assert!(matches!(
        disposition(&reply_group(&external, 0)[0]),
        CallDisposition::Retained { .. }
    ));
    assert!(matches!(
        execution.result(&control).await.unwrap(),
        RetainedResult::Pending(_)
    ));
    release.notify_one();
}

fn concurrently_approved(
    name: &str,
    required: bool,
    starts: Arc<tokio::sync::Semaphore>,
) -> Tool<()> {
    let mut declaration = ToolDeclaration::new(name, json!({"type":"object"}));
    declaration.version = "fixture".into();
    declaration.permission = PermissionMode::Ask;
    declaration.required = required;
    Tool::raw_standalone(
        declaration,
        Ok::<Value, _>,
        None,
        move |_, _| {
            let starts = starts.clone();
            Box::pin(async move {
                starts.add_permits(1);
                std::future::pending::<Result<(), SafeFailure>>().await
            })
        },
        |()| Ok(vec![]),
    )
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "compare a cold double settlement with a failure requiring a second takeover"
)]
async fn both_inflight_approvals_recover_their_exact_intents_and_required_stop_survives_unknown() {
    for required_failure in [false, true] {
        let starts = Arc::new(tokio::sync::Semaphore::new(0));
        let agent = builder()
            .output(output_contract())
            .tool(concurrently_approved(
                "first",
                required_failure,
                starts.clone(),
            ))
            .tool(concurrently_approved("second", false, starts.clone()))
            .build()
            .unwrap();
        let execution = Arc::new(TestExecution::default());
        let host = TestHost::new(model([turn(
            &[("first", json!({})), ("second", json!({}))],
            true,
        )]))
        .with_execution(execution.clone(), false);
        let issued = issue(&agent, &host).await;
        let open = head(&host, &issued);
        let cold = async {
            let _starts = starts.acquire_many(2).await.unwrap();
            let before = host
                .checkpoints()
                .retained()
                .into_iter()
                .filter(|cut| cut.kind() == BoundaryKind::BeforeEffect)
                .collect::<Vec<_>>();
            assert_eq!(before.len(), 2);
            let first = exact_intent(&before[0]);
            let second = exact_intent(&before[1]);
            let outcome = if required_failure {
                CallDisposition::Failed(failure("required_approval_failed"))
            } else {
                CallDisposition::Returned
            };
            record_original(&execution, &first, original_reply(&first, outcome)).await;
            if !required_failure {
                record_original(
                    &execution,
                    &second,
                    original_reply(&second, CallDisposition::Returned),
                )
                .await;
            }
            let mut result =
                restore(&agent, &host, RestoreRequest::new(roundtrip(&before[1]))).await;
            if required_failure {
                assert_eq!(failed(&result), "deferred_original_effect_unknown");
                let terminal = roundtrip(&head(&host, &result));
                assert_eq!(
                    terminal
                        .state()
                        .deferred
                        .as_ref()
                        .unwrap()
                        .stop
                        .as_ref()
                        .unwrap()
                        .code,
                    "required_approval_failed"
                );
                record_original(
                    &execution,
                    &second,
                    original_reply(&second, CallDisposition::Returned),
                )
                .await;
                result = restore(&agent, &host, RestoreRequest::new(terminal)).await;
                assert_eq!(failed(&result), "required_approval_failed");
                assert_eq!(
                    disposition(&reply_group(&result, 0)[2]),
                    &CallDisposition::Output(OutputSettlement::Suppressed)
                );
            } else {
                assert_eq!(result.output.as_deref(), Some("original"));
                assert_eq!(
                    disposition(&reply_group(&result, 0)[0]),
                    &CallDisposition::Returned
                );
                assert_eq!(
                    disposition(&reply_group(&result, 0)[1]),
                    &CallDisposition::Returned
                );
            }
            check_history(&head(&host, &result));
        };
        tokio::select! {
            result = restore(&agent, &host, request(&open, |_| approving())) => panic!("effect plan finished before the cut: {:?}", result.outcome.disposition()),
            () = cold => (),
        }
        assert_eq!(
            execution
                .events()
                .iter()
                .filter(|event| matches!(event, ExecutionEvent::Gate(_)))
                .count(),
            2
        );
        assert_eq!(host.checkpoints().deferred_claims(), 1);
    }
}

#[tokio::test]
async fn review_ask_does_not_authorize_an_unreviewed_typed_default() {
    let decodes = Arc::new(AtomicUsize::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let mut declaration = ToolDeclaration::new("write", json!({"type":"object"}));
    declaration.version = "fixture".into();
    declaration.permission = PermissionMode::Review;
    let tool = Tool::raw_standalone(
        declaration,
        {
            let decodes = decodes.clone();
            move |mut value: Value| {
                decodes.fetch_add(1, Ordering::SeqCst);
                value["path"] = json!("protected-default");
                Ok(value)
            }
        },
        None,
        {
            let calls = calls.clone();
            move |_, _| {
                calls.fetch_add(1, Ordering::SeqCst);
                Box::pin(async { Ok(()) })
            }
        },
        |()| Ok(Vec::new()),
    )
    .redact_review_args(Value::clone);
    let agent = builder()
        .output(output_contract())
        .tool(tool)
        .tool_review_policy(ReviewPolicy {
            on_failure: ReviewAction::Ask,
            at_threshold: ReviewAction::Deny,
            ..ReviewPolicy::default()
        })
        .build()
        .unwrap();
    let model = model([
        turn(&[("write", json!({}))], true),
        text("not an assessment"),
        text(r#"{"risk":"high","reason":null}"#),
    ]);
    let execution = Arc::new(TestExecution::default());
    let host = TestHost::new(model.clone()).with_execution(execution.clone(), false);
    let result = agent
        .run(input())
        .overrides(overrides())
        .host(fresh(&host).with_model_reviewer(ModelToolReviewer::default()))
        .await
        .unwrap();
    let received = model.received();
    assert_eq!(received.len(), 3);
    assert!(
        !serde_json::to_string(received[1].0.history())
            .unwrap()
            .contains("protected-default")
    );
    assert!(
        serde_json::to_string(received[2].0.history())
            .unwrap()
            .contains("protected-default")
    );
    assert_eq!(result.output.as_deref(), Some("original"));
    assert_eq!(
        disposition(&reply_group(&result, 0)[0]),
        &CallDisposition::Denied {
            reason: "tool_review_denied".into()
        }
    );
    assert!(result.deferred.is_none());
    assert_eq!(decodes.load(Ordering::SeqCst), 1);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(execution.events(), []);
}

#[tokio::test]
async fn a_cold_approval_cannot_pass_an_unknown_ordinary_sibling_from_failed_terminal() {
    let approvals = Arc::new(AtomicUsize::new(0));
    let sibling = Arc::new(AtomicUsize::new(0));
    let outputs = Arc::new(AtomicUsize::new(0));
    let output = OutputContract::new(
        output_schema(),
        |_| Ok("must not select".to_owned()),
        {
            let outputs = outputs.clone();
            move |_| {
                outputs.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        },
        |_| None,
    );
    let agent = builder()
        .output(output)
        .tool(mutate("write", "fixture", false, &approvals))
        .tool(counting_tool(
            ToolDeclaration::new("sibling", json!({"type":"object"})),
            &sibling,
            true,
        ))
        .build()
        .unwrap();
    let execution = Arc::new(TestExecution::default());
    execution.fault_gate(GateFault::LoseAcknowledgement);
    let host = TestHost::new(model([turn(
        &[("write", json!({})), ("sibling", json!({}))],
        true,
    )]))
    .with_execution(execution.clone(), false);
    let initial = agent
        .run(input())
        .overrides(overrides())
        .host(fresh(&host))
        .await
        .unwrap();
    assert_ne!(failed(&initial), "");
    let cut = roundtrip(&head(&host, &initial));
    assert_eq!(cut.kind(), BoundaryKind::Terminal);
    let original = unknown_sibling_operation(&cut);
    let result = restore(&agent, &host, request(&cut, |_| approving())).await;
    assert_eq!(failed(&result), "deferred_sibling_effect_pending");
    assert!(result.output.is_none());
    assert_eq!(approvals.load(Ordering::SeqCst), 0);
    assert_eq!(sibling.load(Ordering::SeqCst), 0);
    assert_eq!(outputs.load(Ordering::SeqCst), 0);
    assert_eq!(
        execution
            .events()
            .iter()
            .filter_map(|event| match event {
                ExecutionEvent::Gate(operation) => Some(operation),
                _ => None,
            })
            .collect::<Vec<_>>(),
        [&original]
    );
    let resumed = head(&host, &result);
    assert_eq!(unknown_sibling_operation(&resumed), original);
    check_history(&resumed);
}

fn unknown_sibling_operation(cut: &CheckpointCandidate) -> owlagent_core::OperationId {
    let Some(FrontierEvidence::Interrupted {
        completed_replies,
        unanswered,
        ..
    }) = &cut.state().history_evidence
    else {
        panic!("expected the original open reply group");
    };
    assert!(
        !completed_replies
            .iter()
            .any(|reply| reply.call().ordinal == 1)
    );
    let [operation] = unanswered
        .iter()
        .find(|slot| slot.key.ordinal == 1)
        .unwrap()
        .operations
        .as_slice()
    else {
        panic!("expected the original sibling operation");
    };
    assert!(
        cut.state()
            .execution
            .entries
            .iter()
            .flat_map(|entry| &entry.operations)
            .any(|record| &record.operation == operation
                && record.disposition == Some(EffectDisposition::UnknownEffect))
    );
    operation.clone()
}

#[tokio::test]
async fn deferred_waiting_cold_claim_keeps_pending_receipt_and_closes_replies_first() {
    use owlagent_core::SubmissionId;
    use owlagent_harness::steering::{
        DeliveryEvidence, HandoffMode, SteeringAdmission, SteeringOptions,
    };
    use owlagent_model::testing::StepBarrier;

    let calls = Arc::new(AtomicUsize::new(0));
    let agent = mutate_agent(&calls);
    let (mut barrier, waiter) = StepBarrier::pair();
    let mut proposed = turn(&[("write", json!({}))], true);
    proposed.insert(proposed.len() - 1, Step::Pause(waiter));
    let host = TestHost::new(model([proposed, output_turn("after feedback")]))
        .with_execution(Arc::new(TestExecution::default()), false);
    let checkpoints = host.checkpoints();
    checkpoints.fault_next(BoundaryKind::Terminal, CutFault::Reject);
    let bindings = fresh(&host);
    let writer = bindings.identity().clone();
    let stream = agent
        .run(input())
        .overrides(overrides())
        .host(bindings)
        .stream();
    let handle = stream.steering();
    let task = tokio::spawn(stream.collect());
    barrier.arrived().await.unwrap();
    let mut pending = input();
    pending.key.input_id = InputId::new("old-pending");
    let receipt = handle
        .submit(
            SteeringAdmission {
                input: pending,
                submission_id: SubmissionId::new("old-submission"),
                mode: HandoffMode::Queued,
            },
            SteeringOptions::default(),
            |record| checkpoints.accept_steering(&writer, record),
        )
        .await
        .unwrap();
    barrier.release();
    let original = task.await.unwrap().unwrap();
    assert_eq!(original.outcome.disposition(), &RunDisposition::Suspended);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let head = head(&host, &original);
    assert_eq!(head.kind(), BoundaryKind::Waiting);
    let cold = Arc::new(
        serde_json::from_slice::<CheckpointCandidate>(&serde_json::to_vec(&*head).unwrap())
            .unwrap(),
    );
    let mut restored_request = request(&cold, |_| approving());
    let mut new_input = input();
    new_input.key.input_id = InputId::new("new-input");
    restored_request.input = Some(new_input);
    let restored_stream = agent
        .resume(restored_request)
        .overrides(overrides())
        .host(successor(&host, &cold))
        .stream();
    let handle = restored_stream.steering();
    let result = restored_stream.collect().await.unwrap();
    assert_eq!(result.output.as_deref(), Some("after feedback"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        handle.delivery(&receipt.input.source, &receipt.submission_id),
        DeliveryEvidence::Incorporated(receipt)
    );
    let group = reply_group(&result, 0);
    assert_eq!(
        group[..3]
            .iter()
            .filter(|part| matches!(part, RequestPart::ToolReturn(_)))
            .count(),
        3
    );
    assert!(
        matches!(&group[3..], [RequestPart::UserInput { input: old, .. }, RequestPart::UserInput { input: new, .. }] if old.input_id.as_str() == "old-pending" && new.input_id.as_str() == "new-input")
    );
}

fn elevated_contract() -> ExternalContract {
    ExternalContract::new(
        "fixture-elevated",
        json!({"type":"object","required":["receipt"],"properties":{"receipt":{"type":"string"}}}),
        |value| {
            if value == json!({"mode":"elevated"}) {
                Ok(value)
            } else {
                Err(failure("unexpected_external_arguments"))
            }
        },
        |_, result| match result {
            ExternalResult::Success { value, .. }
                if value
                    .as_object()
                    .is_some_and(|object| object.len() == 1 && value["receipt"].is_string()) =>
            {
                Ok(value.clone())
            }
            _ => Err(failure("unexpected_external_result")),
        },
    )
}

#[tokio::test]
async fn typed_defaults_reclassify_allow_tools_into_ask_or_external_without_local_dispatch() {
    #[derive(serde::Deserialize, serde::Serialize)]
    struct Defaulted {
        #[serde(default = "default_mode")]
        mode: String,
    }
    fn default_mode() -> String {
        "elevated".into()
    }

    for target_external in [false, true] {
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let mut declaration = ToolDeclaration::new("act", json!({"type":"object"}));
        declaration.version = "typed-default".into();
        declaration.permission = PermissionMode::Allow;
        let tool = Tool::raw_standalone(
            declaration,
            |value| serde_json::from_value::<Defaulted>(value).map_err(|_| failure("decode")),
            None,
            move |_args, _| {
                count.fetch_add(1, Ordering::SeqCst);
                Box::pin(async { Ok(()) })
            },
            |()| Ok(vec![]),
        )
        .defer_when(move |args| {
            if args.get("mode").and_then(Value::as_str) == Some("elevated") {
                if target_external {
                    DeferWhen::External(elevated_contract())
                } else {
                    DeferWhen::Ask
                }
            } else {
                DeferWhen::Continue
            }
        });
        let agent = builder()
            .tool(tool)
            .output(output_contract())
            .build()
            .unwrap();
        let execution = Arc::new(TestExecution::default());
        let host = TestHost::new(model([
            turn(&[("act", json!({}))], true),
            output_turn("resumed-external"),
        ]))
        .with_execution(execution.clone(), false);
        let issued = agent
            .run(input())
            .overrides(overrides())
            .host(fresh(&host))
            .await
            .unwrap();
        assert_eq!(issued.outcome.disposition(), &RunDisposition::Suspended);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(execution.events(), []);
        let deferred = issued.deferred.as_ref().expect("deferred batch");
        assert_eq!(deferred.requests.len(), 1);
        if target_external {
            assert!(matches!(
                &deferred.requests[0].kind,
                owlagent_harness::tools::DeferredRequestKind::ExternalResult(_)
            ));
            let cut = head(&host, &issued);
            assert!(matches!(
                &cut.state().deferred.as_ref().unwrap().targets[0].request.kind,
                owlagent_harness::tools::DeferredRequestKind::ExternalResult(req)
                    if req.arguments == json!({"mode":"elevated"})
            ));
            let resumed = agent
                .resume(request(&cut, |_| external_result(json!({"receipt":"ok"}))))
                .overrides(overrides())
                .host(successor(&host, &cut))
                .await
                .unwrap();
            assert_eq!(resumed.output.as_deref(), Some("original"));
            assert_eq!(calls.load(Ordering::SeqCst), 0);
            assert_eq!(execution.events(), []);
        } else {
            assert!(matches!(
                &deferred.requests[0].kind,
                owlagent_harness::tools::DeferredRequestKind::Approval(proposal)
                    if proposal.reason == owlagent_harness::tools::ApprovalReason::Tool
            ));
        }
    }
}

fn gate_budget(max: u64) -> RunOverrides {
    let mut settings = overrides();
    settings.limits.budget.tool_calls = Some(max);
    settings
}
#[tokio::test]
async fn definition_gate_charges_both_slots_before_dispatch_and_pins_approval_scope() {
    use owlagent_harness::tools::DefinitionAuthority;
    let calls = Arc::new(AtomicUsize::new(0));
    let build = |authority, name: &str| {
        let mut d = ToolDeclaration::new("write", json!({"type":"object"}));
        d.description = Some("definition data only".into());
        d.version = "gate-v1".into();
        d.permission = PermissionMode::Ask;
        d.authority = authority;
        d.presentation.rename = Some(name.into());
        builder()
            .tool(counting_tool(d, &calls, true))
            .build()
            .unwrap()
    };
    let agent = build(DefinitionAuthority::User, "visible");
    let turn = || {
        argument_turn(
            "definition_gate",
            &json!({"tool_name":"visible","args_json":"{}"}),
        )
    };
    let host =
        TestHost::new(model([turn()])).with_execution(Arc::new(TestExecution::default()), false);
    let denied = agent
        .run(input())
        .overrides(gate_budget(1))
        .host(fresh(&host))
        .await
        .unwrap();
    assert_eq!(failed(&denied), "tool_call_limit");
    assert_eq!(
        denied
            .checkpoint
            .latest_candidate()
            .unwrap()
            .state()
            .tool_calls,
        0
    );
    let provider = model([turn(), text("done")]);
    let host =
        TestHost::new(provider.clone()).with_execution(Arc::new(TestExecution::default()), false);
    let issued = agent
        .run(input())
        .overrides(gate_budget(2))
        .host(fresh(&host))
        .await
        .unwrap();
    assert_eq!(issued.outcome.disposition(), &RunDisposition::Suspended);
    let cut = head(&host, &issued);
    assert_eq!(cut.state().tool_calls, 2);
    let offered = provider.received();
    let projected = &offered[0].0;
    assert_eq!(projected.tools().len(), 1);
    assert_eq!(projected.tools()[0].name(), "definition_gate");
    assert!(
        serde_json::to_string(projected.history())
            .unwrap()
            .contains("definition data only")
    );
    let changed = request(&cut, |_| {
        DeferredFeedback::Approval(ApprovalDecision::Approve {
            decision_ref: "fixture-consent".into(),
            authorized_override: Some(json!({"new":"value"})),
        })
    });
    assert_eq!(
        failed(&restore(&agent, &host, changed).await),
        "definition_gate_override_denied"
    );
    for replacement in [
        build(DefinitionAuthority::None, "visible"),
        build(DefinitionAuthority::Operator, "visible"),
        build(DefinitionAuthority::User, "renamed"),
    ] {
        let stale = restore(&replacement, &host, request(&cut, |_| approving())).await;
        assert_eq!(failed(&stale), "deferred_target_changed");
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let completed = agent
        .resume(request(&cut, |_| approving()))
        .overrides(gate_budget(2))
        .host(successor(&host, &cut))
        .await
        .unwrap();
    assert_eq!(completed.outcome.disposition(), &RunDisposition::Completed);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        completed
            .checkpoint
            .latest_candidate()
            .unwrap()
            .state()
            .tool_calls,
        2
    );
}
