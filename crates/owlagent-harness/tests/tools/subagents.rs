use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Mutex,
    time::Duration,
};

use futures_util::StreamExt;
use owlagent_core::BoxFuture;
use owlagent_core::{ExecutionId, RunId};
use owlagent_harness::{
    RunEvent,
    checkpoint::{CheckpointCandidate, CheckpointCompatibility, PassiveChild, RestoreRequest},
    composition::BuildError,
    run::{EgressPolicy, ModelBinding, RunBindings, RunIdentity, RunMode, RunObservation},
    steering::{HandoffAction, HandoffMode, SteeringAdmission, SteeringReceipt},
    subagents::{
        self, AdmissionOutcome, ChildEdge, InlineApproval, InlineHost, InlineInvocation,
        ParentCall, SubagentOperator,
    },
    tools::{
        DeferWhen, EffectEvidence, EffectGate, EffectIntent, ExecutionObligation, GateDecision,
        ModelToolReviewer, OrderingPolicy, ReviewAction, ReviewPolicy, ToolPermissions,
    },
};
use owlagent_model::{
    AdmittedGeneration, CancellationToken, GenerationAdmission, GenerationAdmissionRequest,
    testing::StepBarrier,
};
use tokio::sync::Notify;

use super::*;

fn edge(name: &str, child: &Agent<(), String>) -> ChildEdge {
    ChildEdge::new(
        name,
        child.definition().clone(),
        CheckpointCompatibility {
            definition: "script-v1".into(),
            output: "text-v1".into(),
        },
        "explicit-child",
    )
}

#[test]
fn rejects_duplicate_edges_and_logical_cycles_at_build() {
    let leaf = AgentBuilder::new("leaf").unpriced().build().unwrap();
    let nested = AgentBuilder::new("nested")
        .unpriced()
        .subagent_edge(edge("under", &leaf))
        .build()
        .unwrap();
    assert!(matches!(
        AgentBuilder::new("leaf")
            .unpriced()
            .subagent_edge(edge("back", &nested))
            .build(),
        Err(BuildError::ChildCycle)
    ));
    assert!(matches!(
        builder()
            .subagent_edge(edge("same", &leaf))
            .subagent_edge(edge("same", &leaf))
            .build(),
        Err(BuildError::DuplicateChildName)
    ));
    assert_eq!(
        builder()
            .subagent_edge(edge("one", &leaf))
            .subagent_edge(edge("two", &leaf))
            .build()
            .unwrap()
            .definition()
            .child_edges()
            .count(),
        2
    );
}

type FixtureResources = dyn Fn(&InlineInvocation) -> subagents::InlineResources + Send + Sync;
type FixtureClaim =
    dyn Fn(&InlineInvocation) -> BoxFuture<'static, Result<(), SafeFailure>> + Send + Sync;

struct InlineFixture {
    model: Arc<ScriptedModel>,
    approvals: Arc<AtomicUsize>,
    resources: Arc<FixtureResources>,
    nested: Option<Arc<dyn InlineHost>>,
    generation: Option<Arc<dyn GenerationAdmission>>,
    reviewer: Option<ModelToolReviewer>,
    claim: Option<Arc<FixtureClaim>>,
}

impl InlineFixture {
    fn new(model: Arc<ScriptedModel>) -> Self {
        Self {
            model,
            approvals: Arc::default(),
            resources: Arc::new(|_| subagents::InlineResources::default()),
            nested: None,
            generation: None,
            reviewer: None,
            claim: None,
        }
    }
}

impl InlineHost for InlineFixture {
    fn principal(&self, _: &ParentCall, edge: &ChildEdge) -> Result<String, SafeFailure> {
        Ok(format!("explicit:{}", edge.name))
    }

    fn claim(&self, invocation: &InlineInvocation) -> BoxFuture<'_, Result<(), SafeFailure>> {
        if let Some(claim) = &self.claim {
            claim(invocation)
        } else {
            Box::pin(async { Ok(()) })
        }
    }

    fn resources(&self, run: &InlineInvocation) -> subagents::InlineResources {
        (self.resources)(run)
    }

    fn bind(&self, run: &InlineInvocation) -> Result<RunBindings<'static>, SafeFailure> {
        let approvals = self.approvals.clone();
        let mut bindings = RunBindings::new(
            run.child.clone(),
            ModelBinding::new(self.model.clone(), EgressPolicy::LocalOnly),
            Arc::new(|_, _| true),
            CancellationToken::new(),
        )
        .with_dependencies(())
        .with_thread_ordering(Arc::new(owlagent_harness::tools::ThreadOrdering::new(
            run.child.history.thread_id.clone(),
            Arc::new(|_, _| true),
        )))
        .with_inline_approver(Arc::new(move |request| {
            assert!(request.identity.principal.starts_with("explicit:"));
            approvals.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {
                Some(InlineApproval {
                    decision_ref: "in-turn".into(),
                    current: Arc::new(|| true),
                })
            })
        }))
        .replace_host_configuration(owlagent_harness::run::HostConfiguration {
            mode: RunMode::Standalone,
            deferred_tools_supported: true,
            ..owlagent_harness::run::HostConfiguration::default()
        });
        if let Some(check) = &self.generation {
            bindings = bindings.with_generation_admission(check.clone());
        }
        if let Some(reviewer) = &self.reviewer {
            bindings = bindings.with_model_reviewer(reviewer.clone());
        }
        if let Some(nested) = &self.nested {
            bindings = bindings.with_inline_host(nested.clone());
        }
        if let Some(cut) = &run.previous {
            assert!(run.previous_ref.is_some());
            assert!(run.previous_origin.is_some());
            bindings = bindings
                .with_publication_selection(owlagent_harness::checkpoint::PublicationSelection {
                    scope: run.child.history.clone(),
                    writer_run: run.child.run_id.clone(),
                    predecessor_cut_id: Some(cut.cut_id().clone()),
                    base_revision: cut.base_revision() + 1,
                    writer_epoch: cut.writer_epoch() + 1,
                })
                .with_restore_authority(Arc::new(NestedAuthority(cut.clone())));
        }
        Ok(bindings)
    }
}

#[tokio::test]
#[cfg_attr(
    feature = "otel",
    expect(
        clippy::too_many_lines,
        reason = "verify inline observation, checkpoint, and trace ordering together"
    )
)]
async fn real_inline_children_claim_distinct_identities_and_forward_events_before_result() {
    let count = Arc::new(AtomicUsize::new(0));
    let approvals = Arc::new(AtomicUsize::new(0));
    let mut tool = ToolDeclaration::new("child_action", json!({"type":"object"}));
    tool.permission = PermissionMode::Ask;
    #[cfg(feature = "otel")]
    let (_provider, spans, config) = super::trace_fixture();
    let child = AgentBuilder::new("leaf")
        .default_dependencies(|| ())
        .unpriced()
        .tool(counting_tool(tool, &count, true));
    #[cfg(feature = "otel")]
    let child = child.otel(config());
    let child = child.build().unwrap();
    let parent = builder()
        .subagent_edge(edge("one", &child))
        .subagent_edge(edge("two", &child));
    #[cfg(feature = "otel")]
    let parent = parent.otel(config());
    let parent = parent.build().unwrap();
    let mut turn = argument_turn("delegate", &json!({"name":"one","task":"first"}));
    turn.pop();
    turn.extend([
        call(1, "delegate", false),
        close(1, &json!({"name":"two","task":"second"})),
        finish(FinishReason::ToolRequest),
    ]);
    let host = TestHost::new(model([turn, text("root result")]))
        .with_execution(Arc::new(TestExecution::default()), false);
    let child_host = Arc::new(InlineFixture {
        approvals: approvals.clone(),
        ..InlineFixture::new(model([
            argument_turn("child_action", &json!({})),
            argument_turn("child_action", &json!({})),
            text("one done"),
            text("two done"),
        ]))
    });
    let mut stream = parent
        .run(input())
        .host(host.bindings().0.with_inline_host(child_host))
        .stream();
    let mut last = 0;
    let mut child_ids = BTreeSet::new();
    let mut done = BTreeSet::new();
    let root = loop {
        match stream.next().await.expect("terminal") {
            RunEvent::Observation {
                header,
                observation,
            } => {
                assert!(header.sequence > last);
                last = header.sequence;
                if let RunObservation::Child {
                    parent_run,
                    header: child,
                    observation,
                } = observation
                {
                    assert_eq!(parent_run, header.run_id);
                    assert_ne!(header.thread_id, child.thread_id);
                    if matches!(*observation, RunObservation::ChildStarted { .. }) {
                        assert!(child_ids.insert(child.thread_id.clone()));
                    }
                    if matches!(*observation, RunObservation::ChildFinished { .. }) {
                        assert!(done.insert(child.thread_id));
                    }
                }
            }
            RunEvent::Result(event) => break event.result,
        }
    };
    assert_eq!(
        root.output.as_deref(),
        Some("root result"),
        "{:?}",
        root.outcome.disposition()
    );
    assert_eq!(child_ids.len(), 2);
    assert_eq!(done, child_ids);
    assert_eq!(approvals.load(Ordering::SeqCst), 2);
    assert_eq!(count.load(Ordering::SeqCst), 2);
    let cut = root.checkpoint.latest_candidate().unwrap();
    assert_eq!(cut.state().children.len(), 2);
    for portable in &cut.state().children {
        let owlagent_core::BytesValue::Inline(bytes) = &portable.payload else {
            panic!("local passive child");
        };
        let child: PassiveChild = serde_json::from_slice(bytes).unwrap();
        assert!(child_ids.contains(&child.state.history.scope.thread_id));
        assert!(child.state.environments.is_empty());
    }
    assert_eq!(
        host.evidence().snapshots.len(),
        3,
        "parent and both children have independent ledgers"
    );
    #[cfg(feature = "otel")]
    {
        let spans = spans.get_finished_spans().unwrap();
        let runs: Vec<_> = spans
            .iter()
            .filter(|span| span.name == "harness.run")
            .collect();
        assert_eq!(runs.len(), 3);
        let roots: Vec<_> = runs
            .iter()
            .filter(|run| run.parent_span_id == opentelemetry::trace::SpanId::INVALID)
            .collect();
        assert_eq!(roots.len(), 1);
        let root = roots[0];
        let children: Vec<_> = runs
            .iter()
            .filter(|child| child.parent_span_id != opentelemetry::trace::SpanId::INVALID)
            .collect();
        assert_eq!(children.len(), 2);
        let root_tools: std::collections::HashSet<_> = spans
            .iter()
            .filter(|span| {
                span.name == "execute_tool" && span.parent_span_id == root.span_context.span_id()
            })
            .map(|span| span.span_context.span_id())
            .collect();
        let child_parents: std::collections::HashSet<_> =
            children.iter().map(|child| child.parent_span_id).collect();
        assert_eq!(child_parents, root_tools);
        for child in children {
            let tool = spans
                .iter()
                .find(|span| span.span_context.span_id() == child.parent_span_id)
                .unwrap();
            assert_eq!(tool.name, "execute_tool");
            assert_eq!(tool.parent_span_id, root.span_context.span_id());
            assert_eq!(child.span_context.trace_id(), root.span_context.trace_id());
            assert!(child.links.is_empty());
            assert!(tool.start_time <= child.start_time && child.end_time <= tool.end_time);
        }
    }
}

type Admitted = (
    subagents::SubagentPlan,
    Option<subagents::Predecessor>,
    subagents::Receipt,
);

struct OperatorFixture {
    initial: subagents::Receipt,
    child_host: TestHost,
    queue: Mutex<Option<subagents::Delegate>>,
    head: Mutex<Option<Arc<CheckpointCandidate>>>,
    admissions: Mutex<BTreeMap<subagents::AdmissionKey, Admitted>>,
    waiting: Notify,
    cancelled: AtomicUsize,
}

impl SubagentOperator for OperatorFixture {
    fn delegate(&self, request: subagents::Delegate) -> BoxFuture<'_, AdmissionOutcome> {
        let key = request
            .plan
            .parent
            .key(subagents::AdmissionOperation::Delegate);
        assert_eq!(request.plan.definition.id, request.definition.id());
        let mut admissions = self.admissions.lock().unwrap();
        let disposition = if let Some((plan, _, receipt)) = admissions.get(&key) {
            if *plan == request.plan {
                AdmissionOutcome::Accepted(receipt.clone())
            } else {
                AdmissionOutcome::Conflict
            }
        } else {
            admissions.insert(key, (request.plan.clone(), None, self.initial.clone()));
            assert!(self.queue.lock().unwrap().replace(request).is_none());
            AdmissionOutcome::Unknown
        };
        Box::pin(async move { disposition })
    }

    fn info(
        &self,
        _caller: ParentCall,
        query: subagents::Query,
    ) -> BoxFuture<'_, Result<subagents::Info, SafeFailure>> {
        Box::pin(async move {
            match query {
                subagents::Query::Admission(key) => {
                    let receipt = self.admissions.lock().unwrap()[&key].2.clone();
                    Ok(subagents::Info::Admission(AdmissionOutcome::Accepted(
                        receipt,
                    )))
                }
                subagents::Query::Page {
                    cursor,
                    limit,
                    status,
                } => {
                    assert_eq!(cursor.as_deref(), Some("opaque"));
                    assert_eq!(limit, 1);
                    assert_eq!(status, Some(subagents::ExecutionStatus::Running));
                    Ok(subagents::Info::Page(subagents::ExecutionPage {
                        items: vec![subagents::ExecutionInfo {
                            receipt: self.initial.clone(),
                            status: subagents::ExecutionStatus::Running,
                            resumable: None,
                            answer: None,
                            error: None,
                        }],
                        next_cursor: Some("opaque-next".to_owned()),
                    }))
                }
                subagents::Query::Execution(_) => panic!("unexpected execution lookup"),
            }
        })
    }

    fn wait(
        &self,
        _caller: ParentCall,
        request: subagents::WaitRequest,
    ) -> BoxFuture<'_, Result<Vec<subagents::ExecutionInfo>, SafeFailure>> {
        Box::pin(async move {
            assert_eq!(
                request.executions,
                [ExecutionId::new("job"), ExecutionId::new("other")]
            );
            assert_eq!(request.mode, subagents::SubagentWaitMode::All);
            self.waiting.notify_one();
            std::future::pending().await
        })
    }

    fn steer(
        &self,
        _: ParentCall,
        _: subagents::Steering,
    ) -> BoxFuture<'_, Result<SteeringReceipt, SafeFailure>> {
        panic!("observation yield isn't child steering")
    }
    fn cancel(
        &self,
        _: ParentCall,
        _: ExecutionId,
    ) -> BoxFuture<'_, Result<subagents::CancelAck, SafeFailure>> {
        self.cancelled.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(subagents::CancelAck::Requested) })
    }
    fn resume(&self, request: subagents::Resume) -> BoxFuture<'_, AdmissionOutcome> {
        Box::pin(async move {
            let key = request
                .plan
                .parent
                .key(subagents::AdmissionOperation::Resume);
            let mut admissions = self.admissions.lock().unwrap();
            if let Some((plan, predecessor, receipt)) = admissions.get(&key) {
                return if *plan == request.plan
                    && predecessor.as_ref() == Some(&request.predecessor)
                {
                    AdmissionOutcome::Accepted(receipt.clone())
                } else {
                    AdmissionOutcome::Conflict
                };
            }
            let head = self.head.lock().unwrap();
            let Some(cut) = head.as_ref().filter(|cut| {
                *cut.cut_id() == request.predecessor.cut
                    && request.predecessor.execution == self.initial.execution
                    && request.plan.definition.id == request.definition.id()
            }) else {
                return AdmissionOutcome::Rejected(failure("invalid_predecessor"));
            };
            let scope = &cut.state().history.scope;
            if self
                .child_host
                .checkpoints()
                .head(scope)
                .is_none_or(|head| head.cut_id() != cut.cut_id())
            {
                return AdmissionOutcome::Rejected(failure("stale_writer"));
            }
            let receipt = subagents::Receipt {
                execution: ExecutionId::new("linked-job"),
                thread: scope.thread_id.clone(),
                run: RunId::new(uuid::Uuid::new_v4().to_string()),
                resumed_from: Some(request.predecessor.execution.clone()),
            };
            admissions.insert(
                key,
                (request.plan, Some(request.predecessor), receipt.clone()),
            );
            AdmissionOutcome::Accepted(receipt)
        })
    }
}

fn delegation_and_paged_wait_host() -> (TestHost, Arc<ScriptedModel>) {
    let scripted = model([
        argument_turn("delegate_async", &json!({"name":"one","task":"first"})),
        argument_turn(
            "subagent_info",
            &json!({"cursor":"opaque","limit":1,"status":"running"}),
        ),
        argument_turn(
            "subagent_wait",
            &json!({"executions":["job","other"],"mode":"all","timeout_ms":30000}),
        ),
        text("parent moved on"),
    ]);
    (
        TestHost::new(scripted.clone()).with_execution(Arc::new(TestExecution::default()), true),
        scripted,
    )
}

fn assert_page_returned_to_model(scripted: &ScriptedModel) {
    assert!(scripted.received().iter().any(|(request, _)| {
        serde_json::to_string(request.history())
            .unwrap()
            .contains("opaque-next")
    }));
}

#[tokio::test]
async fn host_controls_and_resolved_leaf_admission_need_no_static_roster() {
    let parent = builder().build().unwrap();
    let leaf = builder().build().unwrap();
    let scripted = model([
        argument_turn(
            "subagent_info",
            &json!({"cursor":"opaque","limit":1,"status":"running"}),
        ),
        argument_turn("subagent_cancel", &json!({"execution":"job"})),
        text("done"),
    ]);
    let host =
        TestHost::new(scripted.clone()).with_execution(Arc::new(TestExecution::default()), true);
    let child_host = TestHost::new(model([text("child")]));
    let child_bindings = child_host.bindings().0;
    let operator = Arc::new(OperatorFixture {
        initial: subagents::Receipt {
            execution: ExecutionId::new("job"),
            thread: child_bindings.identity().history.thread_id.clone(),
            run: child_bindings.identity().run_id.clone(),
            resumed_from: None,
        },
        child_host,
        queue: Mutex::default(),
        head: Mutex::default(),
        admissions: Mutex::default(),
        waiting: Notify::new(),
        cancelled: AtomicUsize::new(0),
    });
    let bindings = host.bindings().0;
    let parent_call = ParentCall::new(
        bindings.identity(),
        owlagent_core::CallKey {
            response_id: owlagent_core::ResponseId::new("fixture"),
            ordinal: 0,
        },
    );
    let mut resolved = edge("dynamic", &leaf);
    let mut parent_limits = owlagent_harness::run::RunLimits::default();
    parent_limits.budget.requests = Some(2);
    resolved.limits.budget.requests = Some(5);
    let plan =
        subagents::Delegate::for_leaf(resolved, "task only".into(), parent_limits, parent_call)
            .unwrap();
    assert_eq!(
        plan.plan.context,
        subagents::AppliedContext::Task {
            task: "task only".into()
        }
    );
    assert_eq!(plan.plan.limits.requests, Some(2));
    assert_eq!(operator.delegate(plan).await, AdmissionOutcome::Unknown);
    let result = parent
        .run(input())
        .host(bindings.with_subagent_operator(operator.clone()))
        .await
        .unwrap();
    assert_eq!(result.output.as_deref(), Some("done"));
    let requests = scripted.received();
    let names: BTreeSet<_> = requests[0]
        .0
        .tools()
        .iter()
        .map(owlagent_model::ToolDefinition::name)
        .collect();
    for name in [
        "subagent_info",
        "subagent_wait",
        "subagent_steer",
        "subagent_cancel",
    ] {
        assert!(names.contains(name));
    }
    for name in ["delegate", "delegate_async", "resume_subagent_async"] {
        assert!(!names.contains(name));
    }
    assert_page_returned_to_model(&scripted);
    assert_eq!(operator.cancelled.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn operator_recovers_lost_admission_and_top_level_wait_yields_only_observation() {
    use super::deferred;
    let calls = Arc::new(AtomicUsize::new(0));
    let mut approval = ToolDeclaration::new("child_approval", json!({"type":"object"}));
    approval.permission = PermissionMode::Ask;
    approval.version = "approval-v1".into();
    let child = AgentBuilder::new("leaf")
        .unpriced()
        .output(output_contract())
        .tool(counting_tool(approval, &calls, true))
        .build()
        .unwrap();
    let parent = builder()
        .subagent_edge(edge("one", &child))
        .build()
        .unwrap();
    let (host, scripted) = delegation_and_paged_wait_host();
    let child_host = TestHost::new(model([vec![
        call(0, "child_approval", false),
        close(0, &json!({})),
        call(1, "answer", true),
        close(1, &json!({"answer":"child completed"})),
        finish(FinishReason::ToolRequest),
    ]]))
    .with_execution(Arc::new(TestExecution::default()), false);
    let child_bindings = deferred::fresh(&child_host);
    let operator = Arc::new(OperatorFixture {
        initial: subagents::Receipt {
            execution: ExecutionId::new("job"),
            thread: child_bindings.identity().history.thread_id.clone(),
            run: child_bindings.identity().run_id.clone(),
            resumed_from: None,
        },
        child_host,
        queue: Mutex::default(),
        head: Mutex::default(),
        admissions: Mutex::default(),
        waiting: Notify::new(),
        cancelled: AtomicUsize::new(0),
    });
    let (bindings, _) = host.checkpoint_bindings();
    let stream = parent
        .run(input())
        .host(bindings.with_subagent_operator(operator.clone()))
        .stream();
    let steering = stream.steering();
    let (result, receipt) = tokio::join!(
        async {
            let result = stream.collect().await.unwrap();
            assert!(
                matches!(result.outcome.disposition(), RunDisposition::Completed),
                "{:?}",
                result.outcome.disposition()
            );
            result
        },
        async {
            tokio::time::timeout(Duration::from_secs(3), operator.waiting.notified())
                .await
                .expect("wait dispatch");
            steering
                .submit(
                    SteeringAdmission {
                        input: RunInput {
                            key: InputKey {
                                source: InputSource::new("tests"),
                                input_id: InputId::new("steering"),
                            },
                            content: vec![Content::Text("move on".into())],
                        },
                        submission_id: owlagent_core::SubmissionId::new("preempt"),
                        mode: HandoffMode::StrictPreempt,
                    },
                    owlagent_harness::steering::SteeringOptions::default(),
                    |_| Ok(()),
                )
                .await
        }
    );
    let receipt = receipt.unwrap();
    assert_eq!(receipt.action, HandoffAction::YieldObservation);
    assert_eq!(result.output.as_deref(), Some("parent moved on"));
    assert_page_returned_to_model(&scripted);
    assert_eq!(operator.admissions.lock().unwrap().len(), 1);
    assert_eq!(operator.cancelled.load(Ordering::SeqCst), 0);
    Box::pin(exercise_independent_child(
        &operator,
        &child,
        child_bindings,
        &calls,
    ))
    .await;
}

async fn exercise_independent_child(
    operator: &OperatorFixture,
    child: &Agent<(), String>,
    bindings: RunBindings<'static>,
    calls: &AtomicUsize,
) {
    use super::deferred;
    let queued = operator
        .queue
        .lock()
        .unwrap()
        .take()
        .expect("parent closure left child queued");
    let input = queued.plan.context.clone().into_input(input().key);
    assert_eq!(queued.definition.id(), child.definition().id());
    let issue = child
        .run(input)
        .overrides(deferred::overrides())
        .host(bindings)
        .await
        .unwrap();
    assert_eq!(issue.outcome.disposition(), &RunDisposition::Suspended);
    let scope = &issue.outcome.identity().history;
    let host = &operator.child_host;
    let waiting = host.checkpoints().head(scope).unwrap();
    assert!(waiting.state().deferred.is_some());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let feedback = deferred::request(&waiting, |_| deferred::approving());
    let winner = deferred::successor(host, &waiting);
    let stale = deferred::successor(host, &waiting);
    let complete = child
        .resume(feedback.clone())
        .overrides(deferred::overrides())
        .host(winner)
        .await
        .unwrap();
    assert_eq!(complete.output.as_deref(), Some("child completed"));
    assert_eq!(
        &complete.outcome.identity().history.thread_id,
        &operator.initial.thread
    );
    assert_ne!(&complete.outcome.identity().run_id, &operator.initial.run);
    let completed = host.checkpoints().head(scope).unwrap();
    let loser = child
        .resume(feedback)
        .overrides(deferred::overrides())
        .host(stale)
        .await
        .unwrap();
    assert!(
        matches!(loser.outcome.disposition(), RunDisposition::Failed(error) if error.code == "deferred_claim_observed")
    );
    assert_eq!(
        host.checkpoints().head(scope).unwrap().cut_id(),
        completed.cut_id()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    operator.head.lock().unwrap().replace(completed.clone());
    let resume = || {
        subagents::Resume::new(
            queued.plan.clone(),
            queued.definition.clone(),
            subagents::Predecessor {
                execution: operator.initial.execution.clone(),
                cut: completed.cut_id().clone(),
            },
        )
    };
    let AdmissionOutcome::Accepted(linked) = operator.resume(resume()).await else {
        panic!("linked resume")
    };
    assert_eq!(
        operator.resume(resume()).await,
        AdmissionOutcome::Accepted(linked.clone())
    );
    let mut conflict = resume();
    conflict.plan.context = subagents::AppliedContext::Task {
        task: "different".into(),
    };
    assert_eq!(operator.resume(conflict).await, AdmissionOutcome::Conflict);
    assert_ne!(linked.execution, operator.initial.execution);
    assert_eq!(
        linked.resumed_from.as_ref(),
        Some(&operator.initial.execution)
    );
    assert_eq!(linked.thread, operator.initial.thread);
    assert_ne!(&linked.run, completed.run_id());
    assert_eq!(operator.admissions.lock().unwrap().len(), 2);
}

struct NestedAuthority(Arc<owlagent_harness::checkpoint::CheckpointCandidate>);
impl owlagent_harness::checkpoint::RestoreAuthority for NestedAuthority {
    fn verify<'a>(
        &'a self,
        _identity: &'a owlagent_harness::run::RunIdentity,
        _selection: &'a owlagent_harness::checkpoint::PublicationSelection,
        request: &'a owlagent_harness::checkpoint::RestoreRequest,
    ) -> BoxFuture<'a, Result<(), SafeFailure>> {
        Box::pin(async move {
            assert_eq!(self.0.cut_id(), request.cut.cut_id());
            assert!(request.input.is_some());
            Ok(())
        })
    }
}

struct RecordingGate {
    core: Arc<TestExecution>,
    escaped: Mutex<Option<EffectIntent>>,
    lose_ack: bool,
}

impl EffectGate for RecordingGate {
    fn before_effect<'a>(
        &'a self,
        intent: &'a EffectIntent,
    ) -> BoxFuture<'a, Result<GateDecision, SafeFailure>> {
        if intent.effect.method == "escaped_action" {
            assert!(
                self.escaped
                    .lock()
                    .unwrap()
                    .replace(intent.clone())
                    .is_none()
            );
            if self.lose_ack {
                self.core
                    .fault_gate(owlagent_harness::testing::GateFault::LoseAcknowledgement);
            }
        }
        self.core.before_effect(intent)
    }

    fn record<'a>(
        &'a self,
        intent: &'a EffectIntent,
        evidence: EffectEvidence,
    ) -> BoxFuture<'a, Result<(), SafeFailure>> {
        self.core.record(intent, evidence)
    }

    fn reconcile<'a>(
        &'a self,
        caller: &'a RunIdentity,
        intent: &'a EffectIntent,
    ) -> BoxFuture<'a, Result<EffectEvidence, SafeFailure>> {
        self.core.reconcile(caller, intent)
    }
}

fn restore_input(cut: &Arc<CheckpointCandidate>, id: &str) -> RestoreRequest {
    let mut restore = RestoreRequest::new(cut.clone());
    let mut next = input();
    next.key.input_id = InputId::new(id);
    restore.input = Some(next);
    restore
}

fn inline_reference(parts: Vec<RequestPart>) -> String {
    parts
        .into_iter()
        .find_map(|part| match part {
            RequestPart::ToolReturn(part) => {
                part.content.into_iter().find_map(|content| match content {
                    Content::Structured { value, .. } => {
                        value["inline_ref"].as_str().map(str::to_owned)
                    }
                    _ => None,
                })
            }
            _ => None,
        })
        .expect("child ref")
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "three runs exercise the same durable parent and one interrupted child frontier"
)]
async fn interrupted_inline_race_reconciles_the_original_effect_before_reusing_the_cut() {
    let calls = Arc::new(AtomicUsize::new(0));
    let child = AgentBuilder::new("leaf")
        .unpriced()
        .tool(counting_tool(
            ToolDeclaration::new("escaped_action", json!({"type":"object"})),
            &calls,
            true,
        ))
        .build()
        .unwrap();
    let parent = builder()
        .subagent_edge(edge("one", &child))
        .build()
        .unwrap();
    let (mut barrier, waiter) = owlagent_model::testing::StepBarrier::pair();
    let resume = std::iter::once(Step::Pause(waiter))
        .chain(text("child advanced"))
        .collect();
    let child_model = model([
        text("child initial"),
        argument_turn("escaped_action", &json!({})),
        resume,
        text("recovered"),
    ]);
    let execution = Arc::new(TestExecution::default());
    let gate = Arc::new(RecordingGate {
        core: execution.clone(),
        escaped: Mutex::new(None),
        lose_ack: false,
    });
    let reconciled = Arc::new(AtomicUsize::new(0));
    let claim_gate = gate.clone();
    let claims = reconciled.clone();
    let child_host = Arc::new(InlineFixture {
        claim: Some(Arc::new(move |invocation| {
            let escaped = claim_gate.escaped.lock().unwrap().clone();
            let gate = claim_gate.clone();
            let child = invocation.child.clone();
            let claims = claims.clone();
            if escaped.is_some() {
                assert!(invocation.previous_origin.is_some());
            }
            Box::pin(async move {
                if let Some(original) = escaped {
                    assert_ne!(child.run_id, original.run.run_id);
                    assert_eq!(child.history, original.run.history);
                    let evidence = gate.reconcile(&child, &original).await?;
                    assert!(matches!(
                        evidence.disposition,
                        owlagent_core::EffectDisposition::Terminal { .. }
                    ));
                    claims.fetch_add(1, Ordering::SeqCst);
                }
                Ok(())
            })
        })),
        ..InlineFixture::new(child_model.clone())
    });
    let host = TestHost::new(model([
        argument_turn("delegate", &json!({"name":"one","task":"first"})),
        text("saved"),
    ]))
    .with_execution(execution, false);
    let first = parent
        .run(input())
        .host(
            host.checkpoint_bindings()
                .0
                .with_effect_gate(gate.clone())
                .with_inline_host(child_host.clone()),
        )
        .await
        .unwrap();
    let reference = inline_reference(reply_group(&first, 0));
    let args = json!({"name":"one","task":"advance","reference":reference});
    let mut turn = argument_turn("resume_subagent", &args);
    turn.pop();
    turn.extend([
        call(1, "resume_subagent", false),
        close(1, &args),
        finish(FinishReason::ToolRequest),
    ]);
    let host = host.with_model(model([turn]));
    let original = first.checkpoint.latest_candidate().unwrap();
    let restore = restore_input(&original, "next");
    let (bindings, cancel) = host.successor_bindings(&original).unwrap();
    let bindings = bindings
        .with_effect_gate(gate.clone())
        .with_inline_host(child_host.clone());
    let second = tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(parent.resume(restore).host(bindings), async {
            barrier.arrived().await.unwrap();
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            cancel.cancel();
        })
        .0
        .unwrap()
    })
    .await
    .unwrap();
    assert_eq!(second.outcome.disposition(), &RunDisposition::Cancelled);
    assert_eq!(child_model.received().len(), 3);
    assert_eq!(reconciled.load(Ordering::SeqCst), 0);
    let replies = reply_group(&second, 1);
    assert!(replies.iter().any(|part| matches!(part, RequestPart::ToolReturn(part) if matches!(&part.disposition, CallDisposition::Failed(error) if error.code == "child_frontier_claimed"))));
    let head = host
        .checkpoints()
        .head(&original.state().history.scope)
        .unwrap();
    let child_integrity = |cut: &CheckpointCandidate| match &cut.state().children[0].payload {
        owlagent_core::BytesValue::Ref(reference) => reference.integrity.clone(),
        owlagent_core::BytesValue::Inline(_) => panic!("expected an externalized child"),
    };
    assert_eq!(child_integrity(&head), child_integrity(&original));
    let host = host.with_model(model([
        argument_turn("resume_subagent", &args),
        text("done"),
    ]));
    let result = parent
        .resume(restore_input(&head, "recover"))
        .host(
            host.successor_bindings(&head)
                .unwrap()
                .0
                .with_effect_gate(gate)
                .with_inline_host(child_host),
        )
        .await
        .unwrap();
    assert_eq!(
        result.output.as_deref(),
        Some("done"),
        "{:?}",
        result.outcome.disposition()
    );
    assert_eq!(child_model.received().len(), 4);
    assert_eq!(reconciled.load(Ordering::SeqCst), 1);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_ne!(inline_reference(reply_group(&result, 2)), reference);
}

#[tokio::test]
async fn inline_environment_cannot_follow_a_replaced_mount() {
    use owlagent_harness::environment::{Action, EnvironmentCapability, MountCatalog};
    let initial = tempfile::tempdir().unwrap();
    let replacement = tempfile::tempdir().unwrap();
    std::fs::write(replacement.path().join("canary"), b"parent only").unwrap();
    let stat = |path| argument_turn("file_stat", &json!({"path":path}));
    let (mut barrier, waiter) = owlagent_model::testing::StepBarrier::pair();
    let child_model = model([
        std::iter::once(Step::Pause(waiter))
            .chain(stat("canary"))
            .collect(),
        text("child done"),
    ]);
    let child = AgentBuilder::new("leaf")
        .unpriced()
        .capability_arc(Arc::new(EnvironmentCapability::default()))
        .build()
        .unwrap();
    let parent = builder()
        .subagent_edge(edge("one", &child))
        .capability_arc(Arc::new(EnvironmentCapability::default()))
        .build()
        .unwrap();
    let (mut root_barrier, root_waiter) = owlagent_model::testing::StepBarrier::pair();
    let host = TestHost::new(model([
        std::iter::once(Step::Pause(root_waiter))
            .chain(argument_turn(
                "delegate",
                &json!({"name":"one","task":"probe"}),
            ))
            .collect(),
        argument_turn(
            "file_stat",
            &json!({"alias":"work","path":replacement.path().join("canary").to_str().unwrap()}),
        ),
        text("root done"),
    ]))
    .with_execution(Arc::new(TestExecution::default()), false);
    let (bindings, controller) = host
        .bindings()
        .0
        .bind_mounts(MountCatalog::new([], None).unwrap());
    let known_mount = Arc::new(Mutex::new(None));
    let grant = known_mount.clone();
    let child_host = Arc::new(InlineFixture {
        resources: Arc::new(move |_| {
            let id = grant.lock().unwrap().unwrap();
            let mut resources = subagents::InlineResources::default();
            resources.environment = Some(subagents::BorrowEnvironment {
                mounts: BTreeSet::from([id]),
                default: Some(id),
                actions: BTreeSet::from([Action::Stat]),
            });
            resources
        }),
        ..InlineFixture::new(child_model.clone())
    });
    let (result, ()) = tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(
            parent
                .run(input())
                .host(bindings.with_inline_host(child_host)),
            async {
                root_barrier.arrived().await.unwrap();
                let original = controller
                    .mount(super::objects::local_mount(&initial))
                    .unwrap();
                *known_mount.lock().unwrap() = Some(original);
                assert!(root_barrier.release());
                barrier.arrived().await.unwrap();
                let replacement = controller
                    .replace(super::objects::local_mount(&replacement))
                    .unwrap();
                assert_ne!(original, replacement);
                assert!(barrier.release());
            }
        )
    })
    .await
    .unwrap();
    let result = result.unwrap();
    assert_eq!(
        result.output.as_deref(),
        Some("root done"),
        "{:?}",
        result.outcome.disposition()
    );
    assert!(matches!(
        disposition(&reply_group(&result, 1)[0]),
        CallDisposition::Returned
    ));
    let received = child_model.received();
    assert!(
        has_failed_tool(&received[1].0.history().messages),
        "the old grant must not reach the new mount"
    );
}

fn has_failed_tool(messages: &[Message]) -> bool {
    messages.iter().any(|message| match message {
        Message::Request(request) => request.parts.iter().any(|part| {
            matches!(part, RequestPart::ToolReturn(reply) if matches!(reply.disposition, CallDisposition::Failed(_)))
        }),
        Message::Response(_) => false,
    })
}

#[cfg(feature = "browser")]
#[tokio::test]
async fn inline_browser_requires_explicit_delegation() {
    use owlagent_harness::{
        browser::{
            BrowserBinding, BrowserCatalog, BrowserRuntime, BrowserScope, BrowserTool, TabAccess,
            WebSocketBrowserSource,
        },
        capability::browser::BrowserCapability,
    };
    let child = AgentBuilder::new("leaf")
        .unpriced()
        .capability_arc(Arc::new(BrowserCapability::new([BrowserTool::Tabs])))
        .build()
        .unwrap();
    let parent = builder()
        .capability_arc(Arc::new(BrowserCapability::new([BrowserTool::Tabs])))
        .subagent_edge(edge("empty", &child))
        .subagent_edge(edge("granted", &child))
        .build()
        .unwrap();
    let host = TestHost::new(model([
        argument_turn("delegate", &json!({"name":"empty","task":"empty"})),
        argument_turn("delegate", &json!({"name":"granted","task":"granted"})),
        text("root done"),
    ]))
    .with_execution(Arc::new(TestExecution::default()), false);
    // Preparation alone must not start a CDP connection.
    let scope = BrowserScope::new(
        BrowserRuntime::new(Arc::new(WebSocketBrowserSource::new("ws://127.0.0.1:1"))),
        TabAccess::Owned,
        vec!["owned-tab".into()],
    );
    let bindings = host.bindings().0.with_browsers(
        BrowserCatalog::new(vec![BrowserBinding::new("fixture", scope)], None).unwrap(),
    );
    let child_model = model([text("granted child done")]);
    let child_host = Arc::new(InlineFixture {
        resources: Arc::new(|invocation| {
            let mut resources = subagents::InlineResources::default();
            if invocation.edge == "granted" {
                resources.browsers.push(subagents::BorrowBrowser {
                    key: "fixture".into(),
                    targets: BTreeSet::from(["owned-tab".into()]),
                    tools: BTreeSet::from([BrowserTool::Tabs]),
                });
            }
            resources
        }),
        ..InlineFixture::new(child_model.clone())
    });
    let result = parent
        .run(input())
        .host(bindings.with_inline_host(child_host))
        .await
        .unwrap();
    assert_eq!(
        result.output.as_deref(),
        Some("root done"),
        "{:?}",
        result.outcome.disposition()
    );
    assert!(matches!(
        disposition(&reply_group(&result, 0)[0]),
        CallDisposition::Failed(_)
    ));
    assert!(matches!(
        disposition(&reply_group(&result, 1)[0]),
        CallDisposition::Returned
    ));
    assert_eq!(child_model.received().len(), 1);
    assert!(
        child_model.received()[0]
            .0
            .tools()
            .iter()
            .any(|tool| tool.name() == "browser_tabs")
    );
}

#[tokio::test]
async fn inline_checkpoint_keeps_externalized_grandchild_through_recursive_fork() {
    use owlagent_core::BytesValue;
    use owlagent_harness::{
        checkpoint::{ForkStores, ForkTarget, PublicationSelection},
        run::{CheckpointBlobs, HostConfiguration},
    };
    use owlagent_storage::state::StateBlobStore;
    let leaf = AgentBuilder::new("leaf").unpriced().build().unwrap();
    let branch = AgentBuilder::new("branch")
        .unpriced()
        .subagent_edge(edge("leaf", &leaf))
        .build()
        .unwrap();
    let parent = builder()
        .subagent_edge(edge("branch", &branch))
        .build()
        .unwrap();
    let branch_host = Arc::new(InlineFixture {
        nested: Some(Arc::new(InlineFixture::new(model([text("leaf done")])))),
        ..InlineFixture::new(model([
            argument_turn("delegate", &json!({"name":"leaf","task":"leaf task"})),
            text("branch done"),
        ]))
    });
    let host = TestHost::new(model([
        argument_turn("delegate", &json!({"name":"branch","task":"branch task"})),
        text("root done"),
    ]))
    .with_execution(Arc::new(TestExecution::default()), false);
    let source = host.checkpoints().blobs();
    let config = HostConfiguration {
        checkpoint_blobs: CheckpointBlobs::RequireStore,
        ..HostConfiguration::default()
    };
    let result = parent
        .run(input())
        .host(
            host.bindings()
                .0
                .with_checkpoint_store(source.clone())
                .replace_host_configuration(config)
                .with_inline_host(branch_host),
        )
        .await
        .unwrap();
    assert_eq!(
        result.output.as_deref(),
        Some("root done"),
        "{:?}",
        result.outcome.disposition()
    );
    let cut = result.checkpoint.latest_candidate().unwrap();
    assert_eq!(result.checkpoint.local_pin_cuts(), [cut.cut_id().clone()]);
    assert_eq!(cut.refs().len(), 2);
    let target = ForkTarget::allocate();
    let target_store = TestHost::new(model([])).checkpoints().blobs();
    let fork = cut
        .fork(
            &target,
            &PublicationSelection {
                scope: target.scope.clone(),
                writer_run: RunId::new("fork-run"),
                predecessor_cut_id: None,
                base_revision: 0,
                writer_epoch: 1,
            },
            ForkStores {
                source: Some(source.as_ref()),
                target: Some(target_store.as_ref()),
                rebind_namespace: None,
                verify_external_settlement: None,
            },
            std::time::Instant::now() + Duration::from_secs(3),
        )
        .await
        .unwrap();
    let mut original = cut.state().children[0].clone();
    let mut copied = fork.state().children[0].clone();
    for depth in 0..2 {
        let (BytesValue::Ref(original_ref), BytesValue::Ref(copied_ref)) =
            (&original.payload, &copied.payload)
        else {
            panic!("two externalized generations");
        };
        let decode = |bytes: &[u8]| serde_json::from_slice::<PassiveChild>(bytes).unwrap();
        let old = decode(&source.load(original_ref).await.unwrap());
        let new = decode(&target_store.load(copied_ref).await.unwrap());
        assert_ne!(old.state.history.scope, new.state.history.scope);
        if depth == 0 {
            original = old.state.children[0].clone();
            copied = new.state.children[0].clone();
        }
    }
}

fn delegate_turn(sibling: Option<&str>) -> Vec<Step> {
    let mut turn = argument_turn("delegate", &json!({"name":"one","task":"work"}));
    if let Some(name) = sibling {
        turn.pop();
        turn.extend([
            call(1, name, false),
            close(1, &json!({})),
            finish(FinishReason::ToolRequest),
        ]);
    }
    turn
}

#[tokio::test]
async fn inline_approval_refuses_external_work_and_approves_local_work() {
    for (permission, effective_external) in
        [(PermissionMode::Ask, false), (PermissionMode::Review, true)]
    {
        external_during_inline_approval(permission, effective_external).await;
    }
}

async fn external_during_inline_approval(permission: PermissionMode, effective_external: bool) {
    let dispatched = Arc::new(AtomicUsize::new(0));
    let calls = dispatched.clone();
    let mut declaration = ToolDeclaration::new("child_action", json!({"type":"object"}));
    declaration.permission = permission;
    let tool = Tool::raw_standalone(
        declaration,
        move |mut args: Value| {
            if effective_external && args["normalize"] == true {
                args["external"] = json!(true);
            }
            Ok(args)
        },
        None,
        move |_: Value, _| {
            calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        },
        |()| Ok(Vec::new()),
    )
    .defer_when(|args| {
        if args["external"] == true {
            DeferWhen::External(super::deferred::result_contract())
        } else {
            DeferWhen::Continue
        }
    });
    let child = AgentBuilder::new("leaf")
        .unpriced()
        .tool(tool)
        .tool_review_policy(ReviewPolicy {
            at_threshold: ReviewAction::Ask,
            ..ReviewPolicy::default()
        })
        .build()
        .unwrap();
    let parent = builder()
        .subagent_edge(edge("one", &child))
        .build()
        .unwrap();
    let external = if effective_external {
        json!({"normalize":true})
    } else {
        json!({"external":true})
    };
    let mut turns = Vec::new();
    for request in [external, json!({})] {
        turns.push(argument_turn("child_action", &request));
        if permission == PermissionMode::Review {
            turns.push(text(r#"{"risk":"high","reason":"require approval"}"#));
        }
    }
    turns.push(text("child completed"));
    let child_model = model(turns);
    let approvals = Arc::new(AtomicUsize::new(0));
    let child_host = Arc::new(InlineFixture {
        reviewer: Some(ModelToolReviewer::default()),
        approvals: approvals.clone(),
        ..InlineFixture::new(child_model.clone())
    });
    let host = TestHost::new(model([delegate_turn(None), text("root result")]))
        .with_execution(Arc::new(TestExecution::default()), false);
    let result = parent
        .run(input())
        .host(host.bindings().0.with_inline_host(child_host))
        .await
        .unwrap();
    assert_eq!(result.output.as_deref(), Some("root result"));
    assert!(matches!(
        disposition(&reply_group(&result, 0)[0]),
        CallDisposition::Returned
    ));
    assert_eq!(
        dispatched.load(Ordering::SeqCst),
        1,
        "only the local control may dispatch"
    );
    assert_eq!(approvals.load(Ordering::SeqCst), 1);
    let received = child_model.received();
    let last = received.last().unwrap();
    let history = serde_json::to_string(last.0.history()).unwrap();
    assert!(history.contains("approval_unsupported"), "{history}");
    if permission == PermissionMode::Review {
        assert_eq!(received.len(), 5);
        assert_eq!(received[1].0.tools(), []);
    }
}

#[tokio::test]
async fn child_unknown_keeps_original_correlation_and_fences_the_parent_batch() {
    use owlagent_core::EffectDisposition::UnknownEffect;

    let dispatches = Arc::new(AtomicUsize::new(0));
    let child = AgentBuilder::new("leaf")
        .unpriced()
        .tool(counting_tool(
            ToolDeclaration::new("escaped_action", json!({"type":"object"})),
            &dispatches,
            true,
        ))
        .build()
        .unwrap();
    let mut after = ToolDeclaration::new("after", json!({"type":"object"}));
    after.ordering = OrderingPolicy::Barrier;
    let parent = builder()
        .tool(counting_tool(after, &dispatches, true))
        .subagent_edge(edge("one", &child))
        .build()
        .unwrap();
    let child_host = Arc::new(InlineFixture::new(model([argument_turn(
        "escaped_action",
        &json!({}),
    )])));
    let execution = Arc::new(TestExecution::default());
    let gate = Arc::new(RecordingGate {
        core: execution.clone(),
        escaped: Mutex::new(None),
        lose_ack: true,
    });
    let parent_model = model([delegate_turn(Some("after"))]);
    let host = TestHost::new(parent_model.clone()).with_execution(execution, false);
    let mut stream = parent
        .run(input())
        .host(
            host.bindings()
                .0
                .with_effect_gate(gate.clone())
                .with_inline_host(child_host),
        )
        .stream();
    let mut child_obligations = None;
    let result = loop {
        match stream.next().await.unwrap() {
            RunEvent::Observation {
                observation:
                    RunObservation::Child {
                        header,
                        observation,
                        ..
                    },
                ..
            } => {
                if let RunObservation::ChildFinished {
                    execution_obligations,
                    ..
                } = *observation
                {
                    child_obligations = Some((header, execution_obligations));
                }
            }
            RunEvent::Observation { .. } => (),
            RunEvent::Result(event) => break event.result,
        }
    };
    let (header, obligations) = child_obligations.unwrap();
    let intent = gate.escaped.lock().unwrap().clone().unwrap();
    let [ExecutionObligation::UnownedUnknown(admission)] = obligations.as_slice() else {
        panic!("{obligations:?}");
    };
    assert_eq!(header.run_id, intent.run.run_id);
    assert_eq!(admission.scope, intent.run.history);
    assert_eq!(admission.owner, intent.effect.owner);
    assert_eq!(
        gate.reconcile(&intent.run, &intent)
            .await
            .unwrap()
            .disposition,
        UnknownEffect
    );
    assert!(
        matches!(result.outcome.disposition(), RunDisposition::Failed(error) if error.effect == Some(UnknownEffect))
    );
    assert!(
        matches!(&result.execution_obligations[..], [ExecutionObligation::UnownedUnknown(admission)] if admission.scope == result.outcome.identity().history)
    );
    assert_eq!(dispatches.load(Ordering::SeqCst), 0);
    assert_eq!(parent_model.received().len(), 1);
}

struct DenyChildGeneration(AtomicUsize);

impl GenerationAdmission for DenyChildGeneration {
    fn admit(
        &self,
        _: GenerationAdmissionRequest,
    ) -> BoxFuture<'_, Result<AdmittedGeneration, SafeFailure>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Err(failure("child_generation_refused")) })
    }
}

#[tokio::test]
async fn child_generation_gate_still_denies_when_parent_has_no_generation_gate() {
    let child = AgentBuilder::new("leaf").unpriced().build().unwrap();
    let parent = builder()
        .subagent_edge(edge("one", &child))
        .build()
        .unwrap();
    let gate = Arc::new(DenyChildGeneration(AtomicUsize::new(0)));
    let child_model = model([text("should not reach adapter")]);
    let child_host = Arc::new(InlineFixture {
        generation: Some(gate.clone()),
        ..InlineFixture::new(child_model.clone())
    });
    let parent_model = model([delegate_turn(None), text("root result")]);
    let id = RunIdentity {
        history: owlagent_core::HistoryScope {
            thread_id: owlagent_core::ThreadId::new("root"),
            lineage_id: owlagent_core::LineageId::new("root"),
        },
        run_id: RunId::new("root"),
        principal: "parent".into(),
    };
    let execution = Arc::new(TestExecution::default());
    let ordering = execution.ordering(&id.history.thread_id);
    let bindings = RunBindings::new(
        id,
        ModelBinding::new(parent_model, EgressPolicy::LocalOnly),
        Arc::new(|_, _| true),
        CancellationToken::new(),
    )
    .with_effect_gate(execution)
    .with_thread_ordering(ordering)
    .with_inline_host(child_host);
    let result = parent.run(input()).host(bindings).await.unwrap();
    assert_eq!(result.output.as_deref(), Some("root result"));
    assert_eq!(gate.0.load(Ordering::SeqCst), 1);
    assert!(child_model.received().is_empty());
    assert!(
        matches!(disposition(&reply_group(&result, 0)[0]), CallDisposition::Failed(error) if error.code == "child_not_completed")
    );
}

#[tokio::test]
async fn deferred_approval_resumes_delegate_exactly_once() {
    use super::deferred::{approving, fresh, head, overrides, request, successor};

    let child = AgentBuilder::new("leaf").unpriced().build().unwrap();
    let parent = builder()
        .subagent_edge(edge("one", &child))
        .tool_permissions(ToolPermissions {
            rules: [("tool/native/delegate".into(), PermissionMode::Ask)].into(),
            ..ToolPermissions::default()
        })
        .build()
        .unwrap();
    let child_model = model([text("done")]);
    let child_host = Arc::new(InlineFixture::new(child_model.clone()));
    let host = TestHost::new(model([delegate_turn(None), text("root result")]))
        .with_execution(Arc::new(TestExecution::default()), false);
    let issued = parent
        .run(input())
        .overrides(overrides())
        .host(fresh(&host).with_inline_host(child_host.clone()))
        .await
        .unwrap();
    assert_eq!(issued.outcome.disposition(), &RunDisposition::Suspended);
    assert!(child_model.received().is_empty());
    let cut = head(&host, &issued);
    let approval = request(&cut, |_| approving());
    let completed = parent
        .resume(approval.clone())
        .overrides(overrides())
        .host(successor(&host, &cut).with_inline_host(child_host.clone()))
        .await
        .unwrap();
    assert_eq!(
        completed.output.as_deref(),
        Some("root result"),
        "{:?}",
        completed.outcome.disposition()
    );
    assert!(matches!(
        disposition(&reply_group(&completed, 0)[0]),
        CallDisposition::Returned
    ));
    let duplicate = parent
        .resume(approval)
        .overrides(overrides())
        .host(successor(&host, &cut).with_inline_host(child_host))
        .await
        .unwrap();
    assert!(
        matches!(duplicate.outcome.disposition(), RunDisposition::Failed(error) if error.code == "deferred_claim_observed")
    );
    assert_eq!(child_model.received().len(), 1);
}

#[tokio::test]
async fn child_events_drain_while_a_sibling_waits_for_review_to_ask() {
    use super::deferred::{fresh, overrides};

    let dispatched = Arc::new(AtomicUsize::new(0));
    let child = AgentBuilder::new("leaf")
        .unpriced()
        .tool(counting_tool(
            ToolDeclaration::new("child_work", json!({"type":"object"})),
            &dispatched,
            true,
        ))
        .build()
        .unwrap();
    let mut reviewed = ToolDeclaration::new("reviewed", json!({"type":"object"}));
    reviewed.permission = PermissionMode::Review;
    reviewed.version = "1".into();
    let not_approved = Arc::new(AtomicUsize::new(0));
    let parent = builder()
        .subagent_edge(edge("one", &child))
        .tool(counting_tool(reviewed, &not_approved, true))
        .tool_review_policy(ReviewPolicy {
            at_threshold: ReviewAction::Ask,
            ..ReviewPolicy::default()
        })
        .build()
        .unwrap();
    let child_host = Arc::new(InlineFixture::new(model(
        (0..8)
            .map(|_| argument_turn("child_work", &json!({})))
            .chain([text("completed")]),
    )));
    let (mut review, waiter) = StepBarrier::pair();
    let slow_review = std::iter::once(Step::Pause(waiter))
        .chain(text(r#"{"risk":"high","reason":"require approval"}"#))
        .collect();
    let host = TestHost::new(model([delegate_turn(Some("reviewed")), slow_review]))
        .with_execution(Arc::new(TestExecution::default()), false);
    let mut stream = parent
        .run(input())
        .overrides(overrides())
        .host(
            fresh(&host)
                .with_model_reviewer(ModelToolReviewer::default())
                .with_inline_host(child_host),
        )
        .stream();
    let result = tokio::time::timeout(Duration::from_secs(3), async {
        let mut in_review = false;
        let mut observations = 0;
        let mut finished = false;
        let mut released = false;
        loop {
            tokio::select! {
                entered = review.arrived(), if !in_review => {
                    entered.unwrap();
                    in_review = true;
                }
                event = stream.next() => match event.unwrap() {
                    RunEvent::Observation { observation: RunObservation::Child { observation, .. }, .. } => {
                        observations += 1;
                        finished |= matches!(*observation, RunObservation::ChildFinished { disposition: RunDisposition::Completed, .. });
                    }
                    RunEvent::Observation { .. } => (),
                    RunEvent::Result(event) => {
                        assert!(released, "parent returned before child events unblocked review");
                        break event.result;
                    }
                }
            }
            if in_review && observations > 16 && finished && !released {
                assert!(review.release());
                released = true;
            }
        }
    }).await.expect("child events should not wait for approval review to finish");
    assert_eq!(result.outcome.disposition(), &RunDisposition::Suspended);
    assert!(result.deferred.is_some());
    assert_eq!(dispatched.load(Ordering::SeqCst), 8);
    assert_eq!(not_approved.load(Ordering::SeqCst), 0);
}

#[cfg(feature = "otel")]
#[tokio::test]
async fn real_async_submission_carries_only_a_detached_tool_link() {
    use opentelemetry::trace::{SpanContext, SpanId, noop::NoopTracerProvider};
    use owlagent_harness::otel::OtelConfig;
    for (trace_parent, invalid_context) in [(true, false), (false, false), (false, true)] {
        let (_provider, spans, config) = super::trace_fixture();
        let child = AgentBuilder::new("trace-child")
            .default_dependencies(|| ())
            .unpriced()
            .otel(config())
            .build()
            .unwrap();
        let parent = builder().subagent_edge(edge("trace-child", &child));
        let parent = if trace_parent {
            parent.otel(config())
        } else if invalid_context {
            parent.otel(config().with_tracer_provider(NoopTracerProvider::new()))
        } else {
            parent.otel(OtelConfig::default())
        }
        .build()
        .unwrap();
        let host = TestHost::new(model([
            argument_turn(
                "delegate_async",
                &json!({"name":"trace-child","task":"test"}),
            ),
            text("parent done"),
        ]))
        .with_execution(Arc::new(TestExecution::default()), false);
        let child_host = TestHost::new(model([text("child done")]));
        let (bindings, _) = child_host.bindings();
        let operator = Arc::new(OperatorFixture {
            initial: subagents::Receipt {
                execution: ExecutionId::new("job"),
                thread: bindings.identity().history.thread_id.clone(),
                run: bindings.identity().run_id.clone(),
                resumed_from: None,
            },
            child_host,
            queue: Mutex::default(),
            head: Mutex::default(),
            admissions: Mutex::default(),
            waiting: Notify::new(),
            cancelled: AtomicUsize::new(0),
        });
        let result = parent
            .run(input())
            .host(host.bindings().0.with_subagent_operator(operator.clone()))
            .await
            .unwrap();
        assert_eq!(result.output.as_deref(), Some("parent done"));
        let queued = operator.queue.lock().unwrap().take().unwrap();
        let original = queued.otel_link;
        assert_eq!(original.is_some(), trace_parent);
        let link = if invalid_context {
            Some(SpanContext::NONE)
        } else {
            original.clone()
        };
        let child_input = queued.plan.context.into_input(input().key);
        let result = child
            .run(child_input)
            .host(bindings.with_otel_link(link))
            .await
            .unwrap();
        assert_eq!(result.output.as_deref(), Some("child done"));
        let spans = spans.get_finished_spans().unwrap();
        let child = spans
            .iter()
            .rev()
            .find(|span| span.name == "harness.run")
            .unwrap();
        assert_eq!(child.parent_span_id, SpanId::INVALID);
        if let Some(original) = original {
            let tool = spans
                .iter()
                .find(|span| span.name == "execute_tool")
                .unwrap();
            assert_eq!(original.span_id(), tool.span_context.span_id());
            assert_eq!(original.trace_id(), tool.span_context.trace_id());
            assert_ne!(child.span_context.trace_id(), tool.span_context.trace_id());
            assert_eq!(child.links.len(), 1);
            assert_eq!(child.links[0].span_context, original);
            assert_eq!(child.links[0].attributes, []);
        } else {
            assert!(child.links.is_empty());
        }
    }
}
