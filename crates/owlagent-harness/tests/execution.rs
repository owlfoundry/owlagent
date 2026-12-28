use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use owlagent_core::{
    CallArguments, CallDisposition, CallKey, CallReply, Content, EffectDisposition, ErrorKind,
    HistoryScope, InputId, InputKey, InputSource, MediaSource, Message, ModelResponse,
    OccurrenceId, OperationId, RequestPart, ResponseId, ResponsePart, ResponseStatus,
    RetryPromptSource, RunId, SafeFailure, TargetOccurrence, TerminalEffectOutcome, ThreadId,
    ToolCallPart, ToolReturnPart,
};
use owlagent_harness::{
    Agent, AgentBuilder, RunInput,
    capability::media::{NativeImageKey, NativeImageSaver, NativeImageStatus},
    checkpoint::{BoundaryKind, CheckpointCandidate, EffectFrontier, Frontier, RestoreRequest},
    composition::OutputContract,
    run::{
        EgressPolicy, HostConfiguration, ModelBinding, RunBindings, RunDisposition, RunIdentity,
        RunResult, RunUse,
    },
    testing::{
        AdmitFault, CutFault, ExecutionEvent, GateFault, TestExecution, TestHost, TestInvocation,
        prepared_execution,
    },
    tools::{
        CloseStatus, DependencyDecision, EffectEvidence, EffectOwner, EffectTarget,
        ExecutionControl, ExecutionObligation, ExecutionOwner, ExecutionStatus, Foreground,
        OrderingPolicy, RetainedResult, ThreadOrdering, ToolExecutionRuntime,
    },
};
use owlagent_model::{CancellationToken, testing::TestModel};
use serde_json::json;
use tokio::sync::Notify;

fn fixture(retained: bool) -> (Agent<(), String>, TestHost, Arc<TestExecution>) {
    let execution = Arc::new(TestExecution::default());
    let host =
        TestHost::new(Arc::new(TestModel::new())).with_execution(execution.clone(), retained);
    let agent = AgentBuilder::new("fixture")
        .output(OutputContract::text())
        .unpriced()
        .build()
        .unwrap();
    (agent, host, execution)
}

fn input(id: &str) -> RunInput {
    RunInput {
        key: InputKey {
            source: InputSource::new("fixture"),
            input_id: InputId::new(id),
        },
        content: vec![Content::Text(id.into())],
    }
}

fn now() -> Instant {
    tokio::time::Instant::now().into_std()
}

fn required() -> HostConfiguration {
    HostConfiguration {
        required_boundaries: [BoundaryKind::BeforeEffect].into_iter().collect(),
        ..HostConfiguration::default()
    }
}

fn call(response: &str, ordinal: u32) -> CallKey {
    CallKey {
        response_id: ResponseId::new(response),
        ordinal,
    }
}

fn response(id: &str, count: u32) -> ModelResponse {
    ModelResponse {
        status: ResponseStatus::Accepted,
        id: ResponseId::new(id),
        provider_response_id: None,
        parts: (0..count)
            .map(|ordinal| {
                ResponsePart::ToolCall(ToolCallPart {
                    key: call(id, ordinal),
                    provider_call_id: Some("repeated-label".into()),
                    tool_name: "fixture".into(),
                    arguments: Some(CallArguments::Json(json!({"value": 1}))),
                    annotations: BTreeMap::new(),
                })
            })
            .collect(),
        annotations: BTreeMap::new(),
    }
}

fn effect(owner: EffectOwner, op: &str) -> EffectFrontier {
    EffectFrontier {
        owner,
        target: EffectTarget {
            surface: "fixture".into(),
            provider: Some("local".into()),
            device: None,
            generation: Some("generation".into()),
            session: Some("session".into()),
        },
        method: "operate".into(),
        operands: json!({"value":1}).into(),
        proposal: json!("prepared").into(),
        decision: json!("allow").into(),
        operation: OperationId::new(op),
    }
}

fn tool(key: CallKey, path: &[&str], op: &str) -> EffectFrontier {
    effect(
        EffectOwner::Tool {
            occurrence: TargetOccurrence {
                call: key,
                path: path.iter().map(|part| OccurrenceId::new(*part)).collect(),
            },
            execution: None,
        },
        op,
    )
}

#[derive(Default)]
struct Target {
    dispatches: AtomicUsize,
    cleanups: AtomicUsize,
    sent: Notify,
    release: Notify,
}

#[derive(Clone, Copy)]
enum TargetMode {
    Immediate,
    Hold,
    CancelUnknown,
}

fn invocation(
    effect: EffectFrontier,
    policy: OrderingPolicy,
    target: &Arc<Target>,
    mode: TargetMode,
) -> TestInvocation {
    let released = target.clone();
    let cleanup = target.clone();
    TestInvocation::new(
        effect,
        policy,
        move |effect, cancellation| {
            released.dispatches.fetch_add(1, Ordering::Relaxed);
            released.sent.notify_one();
            Box::pin(async move {
                match mode {
                    TargetMode::Immediate => (),
                    TargetMode::Hold => released.release.notified().await,
                    TargetMode::CancelUnknown => {
                        cancellation.cancelled().await;
                        return EffectEvidence::operation(EffectDisposition::UnknownEffect);
                    }
                }
                let reply = if let EffectOwner::Tool { occurrence, .. } = &effect.owner {
                    Some(Arc::new(CallReply::Return(ToolReturnPart {
                        call: occurrence.call.clone(),
                        disposition: CallDisposition::Returned,
                        content: vec![Content::Text(effect.operation.as_str().into())],
                        annotations: BTreeMap::new(),
                    })))
                } else {
                    None
                };
                EffectEvidence {
                    disposition: EffectDisposition::Terminal {
                        outcome: TerminalEffectOutcome::Succeeded,
                    },
                    reply,
                }
            })
        },
        move || {
            Box::pin(async move {
                cleanup.cleanups.fetch_add(1, Ordering::Relaxed);
            })
        },
    )
}

fn replies(messages: &[Message]) -> Vec<&ToolReturnPart> {
    messages
        .iter()
        .filter_map(|message| match message {
            Message::Request(request) => Some(&request.parts),
            Message::Response(_) => None,
        })
        .flatten()
        .filter_map(|part| match part {
            RequestPart::ToolReturn(reply) => Some(reply),
            _ => None,
        })
        .collect()
}

fn latest_replies(result: &RunResult<String>) -> Vec<ToolReturnPart> {
    replies(
        &result
            .checkpoint
            .latest_candidate()
            .unwrap()
            .state()
            .history
            .messages,
    )
    .into_iter()
    .cloned()
    .collect()
}

fn successor(scope: &HistoryScope) -> RunIdentity {
    RunIdentity {
        history: scope.clone(),
        run_id: RunId::new("successor"),
        principal: "test-host".into(),
    }
}

fn control(result: &RunResult<String>) -> ExecutionControl {
    let latest = latest_replies(result);
    let CallDisposition::Retained { execution_id } = &latest.last().unwrap().disposition else {
        panic!("expected retained reply, got {latest:?}")
    };
    ExecutionControl {
        caller: successor(&result.public_history.scope),
        execution: execution_id.clone(),
    }
}

#[tokio::test]
async fn required_before_effect_cut_withholds_gate_and_reconciles_exact_ack() {
    for (fault, gates) in [
        (CutFault::Reject, 0),
        (CutFault::Unknown, 0),
        (CutFault::WrongReceipt, 1),
        (CutFault::LoseAck, 1),
    ] {
        let (agent, host, execution) = fixture(false);
        host.checkpoints()
            .fault_next(BoundaryKind::BeforeEffect, fault);
        let (bindings, _) = host.checkpoint_bindings();
        let target = Arc::new(Target::default());
        let bindings = prepared_execution(
            bindings.replace_host_configuration(required()),
            Some(response("call", 1)),
            vec![invocation(
                tool(call("call", 0), &["target"], "operation"),
                OrderingPolicy::Independent,
                &target,
                TargetMode::Immediate,
            )],
        );
        let result = agent.run(input("input")).host(bindings).await.unwrap();
        assert_eq!(
            execution
                .events()
                .iter()
                .filter(|event| matches!(event, ExecutionEvent::Gate(_)))
                .count(),
            gates,
            "{fault:?}"
        );
        assert_eq!(
            target.dispatches.load(Ordering::Relaxed),
            gates,
            "{fault:?}: {:?}",
            result.outcome.disposition()
        );
        assert_eq!(target.cleanups.load(Ordering::Relaxed), 1);
        if gates > 0 {
            let cut = host
                .checkpoints()
                .retained()
                .into_iter()
                .find(|cut| cut.kind() == BoundaryKind::BeforeEffect)
                .unwrap();
            let decoded =
                serde_json::from_value::<owlagent_harness::checkpoint::CheckpointCandidate>(
                    serde_json::to_value(&*cut).unwrap(),
                )
                .unwrap();
            assert!(decoded == *cut);
            assert_eq!(latest_replies(&result).len(), 1);
        } else {
            assert!(matches!(
                result.outcome.disposition(),
                RunDisposition::Failed(_)
            ));
        }
        if fault == CutFault::Unknown {
            assert_eq!(host.checkpoints().offers().len(), 1);
        }
    }
}

#[tokio::test]
async fn gate_faults_and_lost_intent_never_dispatch() {
    for (fault, disposition) in [
        (GateFault::Refuse, EffectDisposition::NotDispatched),
        (GateFault::ExpiredPermit, EffectDisposition::NotDispatched),
        (
            GateFault::LoseAcknowledgement,
            EffectDisposition::UnknownEffect,
        ),
    ] {
        let (agent, host, execution) = fixture(false);
        execution.fault_gate(fault);
        let target = Arc::new(Target::default());
        let bindings = prepared_execution(
            host.checkpoint_bindings()
                .0
                .replace_host_configuration(required()),
            Some(response("call", 1)),
            vec![invocation(
                tool(call("call", 0), &["target"], "operation"),
                OrderingPolicy::Independent,
                &target,
                TargetMode::Immediate,
            )],
        );
        let result = agent.run(input("input")).host(bindings).await.unwrap();
        assert_eq!(target.dispatches.load(Ordering::Relaxed), 0);
        assert_eq!(target.cleanups.load(Ordering::Relaxed), 1);
        assert!(
            matches!(latest_replies(&result).as_slice(), [ToolReturnPart { disposition: CallDisposition::Interrupted { effect, .. }, .. }] if *effect == disposition)
        );
        assert_eq!(
            result.execution_obligations.len(),
            usize::from(disposition == EffectDisposition::UnknownEffect)
        );
    }
}

#[tokio::test]
async fn identical_admission_reuses_evidence_but_changed_operands_conflict() {
    for changed in [false, true] {
        let (agent, host, execution) = fixture(false);
        let target = Arc::new(Target::default());
        let first = tool(call("call", 0), &["repeat"], "operation");
        let mut second = first.clone();
        if changed {
            second.operands = json!({"value":2}).into();
        }
        let bindings = prepared_execution(
            host.checkpoint_bindings().0,
            Some(response("call", 1)),
            [first, second]
                .map(|effect| {
                    invocation(
                        effect,
                        OrderingPolicy::Independent,
                        &target,
                        TargetMode::Immediate,
                    )
                })
                .into(),
        );
        let result = agent.run(input("input")).host(bindings).await.unwrap();
        assert_eq!(target.dispatches.load(Ordering::Relaxed), 1);
        assert_eq!(target.cleanups.load(Ordering::Relaxed), 2);
        assert_eq!(
            execution
                .events()
                .iter()
                .filter(|event| matches!(event, ExecutionEvent::Gate(_)))
                .count(),
            1
        );
        if changed {
            assert!(
                matches!(result.outcome.disposition(), RunDisposition::Failed(error) if error.code == "execution_admission_conflict")
            );
        } else {
            assert!(matches!(
                latest_replies(&result).as_slice(),
                [ToolReturnPart {
                    disposition: CallDisposition::Returned,
                    ..
                }]
            ));
        }
    }
}

#[tokio::test]
async fn foreground_signals_then_drains_before_and_after_send() {
    for sent in [false, true] {
        let (agent, host, execution) = fixture(false);
        let target = Arc::new(Target::default());
        if !sent {
            execution.fault_gate(GateFault::Pause);
        }
        let (bindings, cancellation) = host.checkpoint_bindings();
        let bindings = prepared_execution(
            bindings.replace_host_configuration(required()),
            Some(response("call", 1)),
            vec![invocation(
                tool(call("call", 0), &["target"], "operation"),
                OrderingPolicy::Independent,
                &target,
                TargetMode::CancelUnknown,
            )],
        );
        let task = tokio::spawn(agent.run(input("input")).host(bindings).stream().collect());
        if sent {
            target.sent.notified().await;
        } else {
            execution.wait_for_gate().await;
        }
        cancellation.cancel();
        if !sent {
            execution.resume_gate();
        }
        let result = task.await.unwrap().unwrap();
        assert_eq!(target.dispatches.load(Ordering::Relaxed), usize::from(sent));
        assert_eq!(target.cleanups.load(Ordering::Relaxed), 1);
        assert!(matches!(
            result.outcome.disposition(),
            RunDisposition::Cancelled
        ));
        let expected = if sent {
            EffectDisposition::UnknownEffect
        } else {
            EffectDisposition::NotDispatched
        };
        assert!(
            matches!(latest_replies(&result).as_slice(), [ToolReturnPart { disposition: CallDisposition::Interrupted { effect, .. }, .. }] if *effect == expected)
        );
    }
}

#[tokio::test(start_paused = true)]
async fn admission_loss_never_lends_the_scope_to_two_owners() {
    for (fault, sends) in [
        (AdmitFault::LoseAcknowledgement, 1),
        (AdmitFault::Unresolved, 0),
        (AdmitFault::Refuse, 0),
    ] {
        let (agent, host, execution) = fixture(true);
        execution.fault_admit(fault);
        let target = Arc::new(Target::default());
        let bindings = prepared_execution(
            host.checkpoint_bindings()
                .0
                .replace_host_configuration(required()),
            Some(response("call", 1)),
            vec![
                invocation(
                    tool(call("call", 0), &["target"], "operation"),
                    OrderingPolicy::Independent,
                    &target,
                    TargetMode::Immediate,
                )
                .retain(now() + Duration::from_secs(10)),
            ],
        );
        let result = agent.run(input("input")).host(bindings).await.unwrap();
        assert_eq!(
            execution.close(now() + Duration::from_secs(1)).await,
            CloseStatus::Closed
        );
        assert_eq!(target.dispatches.load(Ordering::Relaxed), sends);
        assert_eq!(target.cleanups.load(Ordering::Relaxed), 1);
        if fault == AdmitFault::Unresolved {
            assert!(matches!(
                result.execution_obligations.as_slice(),
                [ExecutionObligation::AdmissionUnknown(_)]
            ));
            assert!(
                !execution
                    .events()
                    .iter()
                    .any(|event| matches!(event, ExecutionEvent::Gate(_)))
            );
        }
    }
}

#[cfg(feature = "mcp")]
#[tokio::test(start_paused = true)]
async fn mcp_wait_error_returns_without_publishing_a_receipt_or_resolving_the_effect() {
    for (durable_ready, wait) in [(false, Duration::ZERO), (true, Duration::from_secs(15))] {
        let (agent, host, execution) = fixture(true);
        let target = Arc::new(Target::default());
        let (_hold_ready, ready) = tokio::sync::watch::channel(durable_ready);
        execution.fault_wait(false);
        let bindings = prepared_execution(
            host.checkpoint_bindings().0,
            Some(response("call", 1)),
            vec![
                invocation(
                    tool(call("call", 0), &["target"], "operation"),
                    OrderingPolicy::Barrier,
                    &target,
                    TargetMode::Hold,
                )
                .retain(now() + wait)
                .with_mcp_readiness(ready),
            ],
        );
        let result = tokio::time::timeout(
            Duration::from_secs(1),
            agent.run(input("input")).host(bindings),
        )
        .await
        .expect("an errored wait must not hang the foreground")
        .unwrap();
        assert!(execution.events().contains(&ExecutionEvent::Admit));
        assert!(!execution.events().contains(&ExecutionEvent::ReleaseAttempt));
        assert!(
            result
                .execution_obligations
                .iter()
                .any(|obligation| matches!(
                    obligation,
                    ExecutionObligation::RetainedPending { .. }
                ))
        );
        target.release.notify_one();
        assert_eq!(
            execution.close(now() + Duration::from_secs(1)).await,
            CloseStatus::Closed
        );
    }
}

#[cfg(feature = "mcp")]
#[tokio::test(start_paused = true)]
async fn mcp_wait_error_preserves_an_available_original_result_without_a_receipt() {
    for wait in [Duration::ZERO, Duration::from_secs(15)] {
        let (agent, host, execution) = fixture(true);
        let target = Arc::new(Target::default());
        let (_hold_ready, ready) = tokio::sync::watch::channel(false);
        execution.fault_wait(true);
        let bindings = prepared_execution(
            host.checkpoint_bindings().0,
            Some(response("call", 1)),
            vec![
                invocation(
                    tool(call("call", 0), &["target"], "operation"),
                    OrderingPolicy::Independent,
                    &target,
                    TargetMode::Immediate,
                )
                .retain(now() + wait)
                .with_mcp_readiness(ready),
            ],
        );
        let result = tokio::time::timeout(
            Duration::from_secs(1),
            agent.run(input("input")).host(bindings),
        )
        .await
        .expect("an errored wait must not hang the foreground")
        .unwrap();
        let replies = latest_replies(&result);
        assert_eq!(replies.len(), 1);
        assert_eq!(replies[0].disposition, CallDisposition::Returned);
        assert_eq!(replies[0].content, [Content::Text("operation".into())]);
        assert!(!execution.events().contains(&ExecutionEvent::ReleaseAttempt));
    }
}

#[tokio::test(start_paused = true)]
async fn foreground_release_and_completion_each_freeze_one_canonical_reply() {
    for ready_wins in [false, true] {
        let (agent, host, execution) = fixture(true);
        let target = Arc::new(Target::default());
        let (wait, mode) = if ready_wins {
            (Duration::from_secs(15), TargetMode::Immediate)
        } else {
            (Duration::ZERO, TargetMode::Hold)
        };
        let bindings = prepared_execution(
            host.checkpoint_bindings().0,
            Some(response("call", 1)),
            vec![
                invocation(
                    tool(call("call", 0), &["target"], "operation"),
                    OrderingPolicy::Independent,
                    &target,
                    mode,
                )
                .retain(now() + wait),
            ],
        );
        let result = agent.run(input("input")).host(bindings).await.unwrap();
        let canonical = latest_replies(&result);
        assert_eq!(canonical.len(), 1);
        if ready_wins {
            assert_eq!(canonical[0].disposition, CallDisposition::Returned);
            assert_eq!(canonical[0].content, [Content::Text("operation".into())]);
        } else {
            let control = control(&result);
            let first = execution.release_or_result(&control).await.unwrap();
            assert!(matches!(first, Foreground::Released(_)));
            assert!(matches!(
                execution.result(&control).await.unwrap(),
                RetainedResult::Pending(_)
            ));
            target.release.notify_one();
            assert_eq!(
                execution
                    .wait(&control, now() + Duration::from_secs(1))
                    .await
                    .unwrap(),
                ExecutionStatus::Succeeded
            );
            assert_eq!(execution.release_or_result(&control).await.unwrap(), first);
            let result = execution.result(&control).await.unwrap();
            assert!(matches!(result, RetainedResult::Ready(_)));
            assert_eq!(execution.result(&control).await.unwrap(), result);
            let mut wrong = control;
            wrong.caller.history.thread_id = ThreadId::new("wrong");
            assert!(execution.result(&wrong).await.is_err());
        }
    }
}

#[tokio::test(start_paused = true)]
async fn retained_lease_loss_before_send_or_completion_never_publishes_a_result() {
    for sent in [false, true] {
        let (agent, host, execution) = fixture(true);
        let target = Arc::new(Target::default());
        if !sent {
            execution.fault_gate(GateFault::Pause);
        }
        let bindings = prepared_execution(
            host.checkpoint_bindings().0,
            Some(response("call", 1)),
            vec![
                invocation(
                    tool(call("call", 0), &["target"], "operation"),
                    OrderingPolicy::Independent,
                    &target,
                    TargetMode::Hold,
                )
                .retain(now()),
            ],
        );
        let result = agent.run(input("input")).host(bindings).await.unwrap();
        if sent {
            target.sent.notified().await;
        } else {
            execution.wait_for_gate().await;
        }
        execution.lose_leases();
        if sent {
            target.release.notify_one();
        } else {
            execution.resume_gate();
        }
        let control = control(&result);
        assert_eq!(
            execution
                .wait(&control, now() + Duration::from_secs(1))
                .await
                .unwrap(),
            ExecutionStatus::Lost
        );
        assert_eq!(
            execution.result(&control).await.unwrap(),
            RetainedResult::Lost
        );
        assert_eq!(target.dispatches.load(Ordering::Relaxed), usize::from(sent));
        assert_eq!(target.cleanups.load(Ordering::Relaxed), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn cancel_and_close_are_idempotent_and_do_not_rewrite_release() {
    let (agent, host, execution) = fixture(true);
    let target = Arc::new(Target::default());
    let bindings = prepared_execution(
        host.checkpoint_bindings().0,
        Some(response("call", 1)),
        vec![
            invocation(
                tool(call("call", 0), &["target"], "operation"),
                OrderingPolicy::Independent,
                &target,
                TargetMode::CancelUnknown,
            )
            .retain(now()),
        ],
    );
    let result = agent.run(input("input")).host(bindings).await.unwrap();
    target.sent.notified().await;
    let control = control(&result);
    let receipt = execution.release_or_result(&control).await.unwrap();
    execution.cancel(&control).await.unwrap();
    execution.cancel(&control).await.unwrap();
    assert_eq!(
        execution.close(now() + Duration::from_secs(1)).await,
        CloseStatus::Closed
    );
    assert_eq!(execution.close(now()).await, CloseStatus::Closed);
    assert_eq!(
        execution.release_or_result(&control).await.unwrap(),
        receipt
    );
    assert_eq!(
        execution
            .events()
            .iter()
            .filter(|event| matches!(event, ExecutionEvent::Cancel(_) | ExecutionEvent::Close))
            .count(),
        2
    );
}

#[tokio::test]
async fn media_and_nested_operations_own_distinct_effects_without_new_tool_surfaces() {
    let (agent, host, execution) = fixture(false);
    let target = Arc::new(Target::default());
    let bindings = prepared_execution(
        host.checkpoint_bindings().0,
        Some(response("call", 2)),
        vec![
            invocation(
                tool(call("call", 0), &["outer", "inner-1"], "inner-1"),
                OrderingPolicy::Independent,
                &target,
                TargetMode::Immediate,
            ),
            invocation(
                tool(call("call", 0), &["outer", "inner-2"], "inner-2"),
                OrderingPolicy::Independent,
                &target,
                TargetMode::Immediate,
            ),
            invocation(
                tool(call("call", 1), &["same-target"], "second-call"),
                OrderingPolicy::Independent,
                &target,
                TargetMode::Immediate,
            ),
        ],
    );
    let result = agent.run(input("input")).host(bindings).await.unwrap();
    assert_eq!(target.dispatches.load(Ordering::Relaxed), 3);
    assert_eq!(
        execution
            .events()
            .iter()
            .filter(|event| matches!(event, ExecutionEvent::Gate(_)))
            .count(),
        3
    );
    assert_eq!(latest_replies(&result).len(), 2);
    let bindings = prepared_execution(
        host.checkpoint_bindings().0,
        None,
        vec![invocation(
            effect(
                EffectOwner::MediaSave {
                    media_id: "image".into(),
                },
                "save",
            ),
            OrderingPolicy::Independent,
            &target,
            TargetMode::Immediate,
        )],
    );
    let result = agent.run(input("media")).host(bindings).await.unwrap();
    assert_eq!(target.dispatches.load(Ordering::Relaxed), 4);
    assert_eq!(latest_replies(&result), []);
    assert!(host.checkpoints().retained().iter().any(|cut| matches!(&cut.state().frontier, Frontier::BeforeEffect { effect } if matches!(effect.owner, EffectOwner::MediaSave { .. }))));
}

#[tokio::test]
async fn restored_open_batch_preserves_sibling_and_never_replays_lost_effect() {
    let (agent, host, execution) = fixture(false);
    let target = Arc::new(Target::default());
    host.checkpoints()
        .fault_next(BoundaryKind::Terminal, CutFault::Reject);
    let bindings = prepared_execution(
        host.checkpoint_bindings().0,
        Some(response("call", 2)),
        vec![
            invocation(
                tool(call("call", 0), &["sibling"], "sibling"),
                OrderingPolicy::Independent,
                &target,
                TargetMode::Immediate,
            ),
            invocation(
                tool(call("call", 1), &["original"], "original"),
                OrderingPolicy::Independent,
                &target,
                TargetMode::Immediate,
            ),
        ],
    );
    let result = agent.run(input("input")).host(bindings).await.unwrap();
    let cut = host
        .checkpoints()
        .head(&result.public_history.scope)
        .unwrap();
    assert_eq!(cut.kind(), BoundaryKind::BeforeEffect);
    let (bindings, _) = host.successor_bindings(&cut).unwrap();
    let restored = agent
        .resume(RestoreRequest::new(cut))
        .host(bindings)
        .await
        .unwrap();
    let replies = latest_replies(&restored);
    assert_eq!(replies.len(), 2);
    assert_eq!(replies[0].content, [Content::Text("sibling".into())]);
    assert_eq!(replies[1].content, [Content::Text("original".into())]);
    assert_eq!(target.dispatches.load(Ordering::Relaxed), 2);
    assert_eq!(
        execution
            .events()
            .iter()
            .filter(|event| matches!(event, ExecutionEvent::Gate(_)))
            .count(),
        2
    );
}

async fn ranked(ordering: &owlagent_harness::tools::ThreadOrdering, position: u64) {
    for _ in 0..1000 {
        if ordering.snapshot().high_water >= position {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("position {position} did not reach the Thread order");
}

#[tokio::test(start_paused = true)]
async fn a_cancelled_cross_run_barrier_keeps_old_and_new_successors_behind_retained_work() {
    let (agent, host, execution) = fixture(true);
    let first = Arc::new(Target::default());
    let bindings = prepared_execution(
        host.checkpoint_bindings().0,
        Some(response("first", 1)),
        vec![
            invocation(
                tool(call("first", 0), &["root"], "first"),
                OrderingPolicy::Independent,
                &first,
                TargetMode::Hold,
            )
            .retain(now()),
        ],
    );
    let first_result = agent.run(input("first")).host(bindings).await.unwrap();
    let scope = &first_result.public_history.scope;
    let control = control(&first_result);
    let ordering = execution.ordering(&scope.thread_id);
    let head = host.checkpoints().head(scope).unwrap();
    let mut request = RestoreRequest::new(head.clone());
    request.input = Some(input("switch"));
    let (bindings, cancel_barrier) = host.successor_bindings(&head).unwrap();
    let barrier = Arc::new(Target::default());
    let bindings = prepared_execution(
        bindings,
        Some(response("barrier", 1)),
        vec![invocation(
            tool(call("barrier", 0), &["root"], "barrier"),
            OrderingPolicy::Barrier,
            &barrier,
            TargetMode::Immediate,
        )],
    );
    let barrier_run = tokio::spawn(agent.resume(request).host(bindings).stream().collect());
    ranked(&ordering, 2).await;
    let next = Arc::new(Target::default());
    let build = |id, policy, target: &Arc<Target>| {
        let bindings = prepared_execution(
            host.thread_bindings(scope).0,
            Some(response(id, 1)),
            vec![invocation(
                tool(call(id, 0), &["root"], id),
                policy,
                target,
                TargetMode::Immediate,
            )],
        );
        tokio::spawn(agent.run(input(id)).host(bindings).stream().collect())
    };
    let old = build("older-successor", OrderingPolicy::Independent, &next);
    ranked(&ordering, 3).await;
    cancel_barrier.cancel();
    assert!(matches!(
        barrier_run.await.unwrap().unwrap().outcome.disposition(),
        RunDisposition::Cancelled
    ));
    let new = build("newer-successor", OrderingPolicy::Independent, &next);
    ranked(&ordering, 4).await;
    let bypass = Arc::new(Target::default());
    build("control", OrderingPolicy::Control, &bypass)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(bypass.dispatches.load(Ordering::Relaxed), 1);
    assert_eq!(next.dispatches.load(Ordering::Relaxed), 0);
    assert_eq!(barrier.dispatches.load(Ordering::Relaxed), 0);
    first.release.notify_one();
    assert_eq!(
        execution
            .wait(&control, now() + Duration::from_secs(1))
            .await
            .unwrap(),
        ExecutionStatus::Succeeded
    );
    old.await.unwrap().unwrap();
    new.await.unwrap().unwrap();
    assert_eq!(next.dispatches.load(Ordering::Relaxed), 2);
}

#[tokio::test(start_paused = true)]
async fn authoritative_resolution_and_dependency_release_are_not_replay_permissions() {
    for resolve in [false, true] {
        let (agent, host, execution) = fixture(false);
        execution.fault_gate(GateFault::LoseAcknowledgement);
        let target = Arc::new(Target::default());
        let original = tool(call("call", 0), &["root"], "original");
        let bindings = prepared_execution(
            host.checkpoint_bindings().0,
            Some(response("call", 1)),
            vec![invocation(
                original.clone(),
                OrderingPolicy::Independent,
                &target,
                TargetMode::Immediate,
            )],
        );
        let result = agent.run(input("input")).host(bindings).await.unwrap();
        let scope = &result.public_history.scope;
        let ordering = execution.ordering(&scope.thread_id);
        let entry = ordering.snapshot().entries.remove(0);
        let bindings = prepared_execution(
            host.thread_bindings(scope).0,
            Some(response("barrier", 1)),
            vec![invocation(
                tool(call("barrier", 0), &["root"], "barrier"),
                OrderingPolicy::Barrier,
                &target,
                TargetMode::Immediate,
            )],
        );
        let waiting = tokio::spawn(
            agent
                .run(input("barrier"))
                .host(bindings)
                .stream()
                .collect(),
        );
        ranked(&ordering, 2).await;
        assert_eq!(target.dispatches.load(Ordering::Relaxed), 0);
        let proof = EffectDisposition::NotDispatched;
        let decision = if resolve {
            DependencyDecision::Resolve(proof)
        } else {
            DependencyDecision::ReleaseDependency {
                decision: "operator-unblocked".into(),
            }
        };
        ordering
            .decide(
                &successor(scope),
                &entry.admission,
                &original.operation,
                decision,
            )
            .unwrap();
        waiting.await.unwrap().unwrap();
        let state = ordering.snapshot();
        assert_eq!(
            state.entries[0].operations[0].disposition,
            Some(if resolve {
                proof
            } else {
                EffectDisposition::UnknownEffect
            })
        );
        let bindings = prepared_execution(
            host.thread_bindings(scope).0,
            Some(response("call", 1)),
            vec![invocation(
                original,
                OrderingPolicy::Independent,
                &target,
                TargetMode::Immediate,
            )],
        );
        agent.run(input("duplicate")).host(bindings).await.unwrap();
        assert_eq!(target.dispatches.load(Ordering::Relaxed), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn nested_effect_inherits_the_original_execution_without_a_second_receipt() {
    let (agent, host, execution) = fixture(true);
    let parent = Arc::new(Target::default());
    let bindings = prepared_execution(
        host.checkpoint_bindings().0,
        Some(response("call", 1)),
        vec![
            invocation(
                tool(call("call", 0), &["outer"], "outer"),
                OrderingPolicy::Independent,
                &parent,
                TargetMode::Hold,
            )
            .retain(now()),
        ],
    );
    let original = agent.run(input("outer")).host(bindings).await.unwrap();
    parent.sent.notified().await;
    let control = control(&original);
    let lease = execution.original_lease(&control).unwrap();
    let inner = Arc::new(Target::default());
    // This separately driven fixture publishes only local diagnostic cuts. The selected history
    // remains the originating call's single receipt while its owner calls a nested target.
    let bindings = prepared_execution(
        host.thread_bindings(&original.public_history.scope).0,
        Some(response("call", 1)),
        vec![
            invocation(
                tool(call("call", 0), &["outer", "inner"], "inner"),
                OrderingPolicy::Independent,
                &inner,
                TargetMode::Immediate,
            )
            .nested(lease)
            .retain(now()),
        ],
    );
    let nested = agent.run(input("nested")).host(bindings).await.unwrap();
    assert_eq!(inner.dispatches.load(Ordering::Relaxed), 1);
    assert_eq!(
        execution
            .events()
            .iter()
            .filter(|event| matches!(event, ExecutionEvent::Admit))
            .count(),
        1
    );
    assert!(matches!(
        latest_replies(&nested).as_slice(),
        [ToolReturnPart {
            disposition: CallDisposition::Returned,
            ..
        }]
    ));
    let state = execution
        .ordering(&original.public_history.scope.thread_id)
        .snapshot();
    assert_eq!(state.entries[1].parent, Some(state.entries[0].position));
    assert_eq!(
        state.entries[1].execution.as_ref(),
        Some(&control.execution)
    );
    assert!(state.entries[1].receipt.is_none());
    parent.release.notify_one();
    assert_eq!(
        execution
            .wait(&control, now() + Duration::from_secs(1))
            .await
            .unwrap(),
        ExecutionStatus::Succeeded
    );
    assert_eq!(latest_replies(&original).len(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_runtime_cleans_up_an_accepted_scope_when_the_cut_is_unknown() {
    let (agent, host, execution) = fixture(true);
    host.checkpoints()
        .fault_next(BoundaryKind::BeforeEffect, CutFault::Unknown);
    let target = Arc::new(Target::default());
    let bindings = prepared_execution(
        host.checkpoint_bindings()
            .0
            .replace_host_configuration(required()),
        Some(response("call", 1)),
        vec![
            invocation(
                tool(call("call", 0), &["target"], "operation"),
                OrderingPolicy::Independent,
                &target,
                TargetMode::Immediate,
            )
            .retain(now()),
        ],
    );
    let result = agent.run(input("input")).host(bindings).await.unwrap();
    assert!(matches!(
        result.outcome.disposition(),
        RunDisposition::Failed(_)
    ));
    assert_eq!(
        execution.close(now() + Duration::from_secs(1)).await,
        CloseStatus::Closed
    );
    assert!(
        !execution
            .events()
            .iter()
            .any(|event| matches!(event, ExecutionEvent::Gate(_)))
    );
    assert_eq!(target.dispatches.load(Ordering::Relaxed), 0);
    assert_eq!(target.cleanups.load(Ordering::Relaxed), 1);
    assert_eq!(host.checkpoints().offers().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn an_uncooperative_foreground_send_preserves_unknown_even_after_local_cleanup() {
    let (agent, host, _) = fixture(false);
    let sent = Arc::new(Notify::new());
    let notified = sent.clone();
    let cleaned = Arc::new(AtomicUsize::new(0));
    let cleanups = cleaned.clone();
    let (bindings, cancel) = host.checkpoint_bindings();
    let target = TestInvocation::new(
        tool(call("call", 0), &["target"], "operation"),
        OrderingPolicy::Independent,
        move |_, _| {
            notified.notify_one();
            Box::pin(std::future::pending())
        },
        move || {
            Box::pin(async move {
                cleanups.fetch_add(1, Ordering::Relaxed);
            })
        },
    );
    let bindings = prepared_execution(bindings, Some(response("call", 1)), vec![target]);
    let task = tokio::spawn(agent.run(input("input")).host(bindings).stream().collect());
    sent.notified().await;
    cancel.cancel();
    let result = task.await.unwrap().unwrap();
    assert_eq!(cleaned.load(Ordering::Relaxed), 1);
    assert!(matches!(
        result.execution_obligations.as_slice(),
        [ExecutionObligation::UnownedUnknown(_)]
    ));
    assert!(matches!(
        latest_replies(&result)[0].disposition,
        CallDisposition::Interrupted {
            effect: EffectDisposition::UnknownEffect,
            ..
        }
    ));
}

#[tokio::test]
async fn checkpoint_parser_requires_execution_and_rejects_obligations_fields() {
    let (agent, host, _) = fixture(false);
    let result = agent
        .run(input("input"))
        .host(host.checkpoint_bindings().0)
        .await
        .unwrap();
    let cut = result.checkpoint.latest_candidate().unwrap();
    let mut state_value = serde_json::to_value(cut.state()).unwrap();
    state_value.as_object_mut().unwrap().remove("execution");
    assert!(
        serde_json::from_value::<owlagent_harness::checkpoint::HarnessState>(state_value.clone())
            .is_err()
    );
    for obligations in [json!([]), json!(["orphan"])] {
        let mut with_obligations = state_value.clone();
        with_obligations["obligations"] = obligations;
        assert!(
            serde_json::from_value::<owlagent_harness::checkpoint::HarnessState>(with_obligations)
                .is_err()
        );
    }
    let mut candidate_value = serde_json::to_value(&*cut).unwrap();
    candidate_value["obligations"] = json!([]);
    assert!(
        serde_json::from_value::<owlagent_harness::checkpoint::CheckpointCandidate>(
            candidate_value
        )
        .is_err()
    );
}

#[tokio::test(start_paused = true)]
async fn runtime_loss_before_release_keeps_only_an_unowned_obligation() {
    let (agent, host, execution) = fixture(true);
    execution.fault_gate(GateFault::Pause);
    let target = Arc::new(Target::default());
    let bindings = prepared_execution(
        host.checkpoint_bindings().0,
        Some(response("call", 1)),
        vec![
            invocation(
                tool(call("call", 0), &["target"], "operation"),
                OrderingPolicy::Independent,
                &target,
                TargetMode::Immediate,
            )
            .retain(now() + Duration::from_secs(30)),
        ],
    );
    let task = tokio::spawn(agent.run(input("input")).host(bindings).stream().collect());
    execution.wait_for_gate().await;
    execution.lose_supervision();
    let result = task.await.unwrap().unwrap();
    assert!(matches!(
        result.execution_obligations.as_slice(),
        [ExecutionObligation::UnownedUnknown(_)]
    ));
    assert!(matches!(
        latest_replies(&result)[0].disposition,
        CallDisposition::Interrupted {
            effect: EffectDisposition::UnknownEffect,
            ..
        }
    ));
    execution.resume_gate();
    for _ in 0..1000 {
        if target.cleanups.load(Ordering::Relaxed) != 0 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(target.cleanups.load(Ordering::Relaxed), 1);
    assert_eq!(target.dispatches.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn a_permit_returned_in_the_cancel_poll_never_dispatches() {
    let (agent, host, execution) = fixture(false);
    let (bindings, cancel) = host.checkpoint_bindings();
    execution.cancel_on_permit(cancel);
    let target = Arc::new(Target::default());
    let bindings = prepared_execution(
        bindings,
        Some(response("call", 1)),
        vec![invocation(
            tool(call("call", 0), &["target"], "operation"),
            OrderingPolicy::Independent,
            &target,
            TargetMode::Immediate,
        )],
    );
    let result = agent.run(input("call")).host(bindings).await.unwrap();
    assert!(matches!(
        result.outcome.disposition(),
        RunDisposition::Cancelled
    ));
    assert_eq!(target.dispatches.load(Ordering::Relaxed), 0);
    assert_eq!(target.cleanups.load(Ordering::Relaxed), 1);
    assert!(matches!(
        latest_replies(&result)[0].disposition,
        CallDisposition::Interrupted {
            effect: EffectDisposition::NotDispatched,
            ..
        }
    ));
}

async fn retained_hold(
    agent: &Agent<(), String>,
    host: &TestHost,
) -> (RunResult<String>, Arc<Target>) {
    let target = Arc::new(Target::default());
    let bindings = prepared_execution(
        host.checkpoint_bindings().0,
        Some(response("retained", 1)),
        vec![
            invocation(
                tool(call("retained", 0), &["target"], "retained"),
                OrderingPolicy::Independent,
                &target,
                TargetMode::Hold,
            )
            .retain(now()),
        ],
    );
    let result = agent.run(input("retained")).host(bindings).await.unwrap();
    (result, target)
}

fn fresh_ordering(scope: &HistoryScope) -> Arc<ThreadOrdering> {
    Arc::new(ThreadOrdering::new(
        scope.thread_id.clone(),
        Arc::new(|_, _| true),
    ))
}

#[tokio::test(start_paused = true)]
async fn restoring_an_older_cut_cannot_settle_another_runs_live_barrier() {
    let (agent, host, execution) = fixture(true);
    let (original, retained) = retained_hold(&agent, &host).await;
    retained.sent.notified().await;
    let scope = &original.public_history.scope;
    let cut = host.checkpoints().head(scope).unwrap();
    let ordering = execution.ordering(&scope.thread_id);
    let barrier = Arc::new(Target::default());
    let bindings = prepared_execution(
        host.thread_bindings(scope).0,
        Some(response("barrier", 1)),
        vec![invocation(
            tool(call("barrier", 0), &["target"], "barrier"),
            OrderingPolicy::Barrier,
            &barrier,
            TargetMode::Hold,
        )],
    );
    let barrier_run = tokio::spawn(
        agent
            .run(input("barrier"))
            .host(bindings)
            .stream()
            .collect(),
    );
    ranked(&ordering, 2).await;
    let next = Arc::new(Target::default());
    let bindings = prepared_execution(
        host.successor_bindings(&cut).unwrap().0,
        Some(response("next", 1)),
        vec![invocation(
            tool(call("next", 0), &["target"], "next"),
            OrderingPolicy::Independent,
            &next,
            TargetMode::Immediate,
        )],
    );
    let mut request = RestoreRequest::new(cut);
    request.input = Some(input("next"));
    let next_run = tokio::spawn(agent.resume(request).host(bindings).stream().collect());
    ranked(&ordering, 3).await;
    let state = ordering.snapshot();
    assert_eq!(state.entries[1].owner, ExecutionOwner::Foreground);
    assert_eq!(state.entries[1].operations[0].disposition, None);
    assert_eq!(state.entries[2].predecessors, [2]);
    assert!(
        !execution
            .events()
            .contains(&ExecutionEvent::GateReconcile(OperationId::new("barrier")))
    );
    retained.release.notify_one();
    barrier.sent.notified().await;
    assert_eq!(next.dispatches.load(Ordering::Relaxed), 0);
    barrier.release.notify_one();
    barrier_run.await.unwrap().unwrap();
    next_run.await.unwrap().unwrap();
    assert_eq!(next.dispatches.load(Ordering::Relaxed), 1);
}

#[tokio::test(start_paused = true)]
async fn cold_before_effect_restore_recovers_the_frozen_receipt_after_completion() {
    for stall_result in [false, true] {
        let (agent, host, execution) = fixture(true);
        host.checkpoints()
            .fault_next(BoundaryKind::Terminal, CutFault::Reject);
        let (original, target) = retained_hold(&agent, &host).await;
        target.sent.notified().await;
        let cut = host
            .checkpoints()
            .head(&original.public_history.scope)
            .unwrap();
        assert_eq!(cut.kind(), BoundaryKind::BeforeEffect);
        assert!(cut.state().execution.entries[0].receipt.is_none());
        let control = control(&original);
        let Foreground::Released(receipt) = execution.release_or_result(&control).await.unwrap()
        else {
            panic!("expected the runtime's frozen receipt");
        };
        let expected = latest_replies(&original);
        target.release.notify_one();
        assert_eq!(
            execution
                .wait(&control, now() + Duration::from_secs(1))
                .await
                .unwrap(),
            ExecutionStatus::Succeeded
        );
        assert!(matches!(
            execution.result(&control).await.unwrap(),
            RetainedResult::Ready(_)
        ));
        if stall_result {
            execution.miss_next_result(true);
        }
        let ordering = fresh_ordering(&original.public_history.scope);
        let bindings = host
            .successor_bindings(&cut)
            .unwrap()
            .0
            .with_thread_ordering(ordering.clone());
        let restored = agent
            .resume(RestoreRequest::new(cut))
            .host(bindings)
            .await
            .unwrap();
        assert_eq!(latest_replies(&restored), expected);
        assert_eq!(ordering.snapshot().entries[0].receipt, Some(receipt));
        assert_eq!(restored.execution_obligations.is_empty(), !stall_result);
        assert_eq!(target.dispatches.load(Ordering::Relaxed), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn a_cold_rebound_runtime_wakes_its_waiting_barrier_after_owner_cleanup() {
    for (before_claim, pending_known) in [(true, true), (false, false)] {
        let (agent, host, execution) = fixture(true);
        if before_claim {
            host.checkpoints()
                .fault_next(BoundaryKind::Terminal, CutFault::Reject);
            execution.fault_gate(GateFault::PauseBeforeClaim);
        }
        let (original, target) = retained_hold(&agent, &host).await;
        if before_claim {
            execution.wait_for_gate().await;
        }
        let cut = host
            .checkpoints()
            .head(&original.public_history.scope)
            .unwrap();
        assert_eq!(
            cut.kind(),
            if before_claim {
                BoundaryKind::BeforeEffect
            } else {
                BoundaryKind::Terminal
            }
        );
        let ordering = fresh_ordering(&original.public_history.scope);
        let barrier = Arc::new(Target::default());
        let bindings = prepared_execution(
            host.successor_bindings(&cut)
                .unwrap()
                .0
                .with_thread_ordering(ordering.clone()),
            Some(response("barrier", 1)),
            vec![invocation(
                tool(call("barrier", 0), &["target"], "barrier"),
                OrderingPolicy::Barrier,
                &barrier,
                TargetMode::Immediate,
            )],
        );
        let terminal = original.checkpoint.latest_candidate().unwrap();
        assert_eq!(terminal.kind(), BoundaryKind::Terminal);
        let mut wire = serde_json::to_value(terminal.as_ref()).unwrap();
        wire["state"].as_object_mut().unwrap().remove("execution");
        assert!(serde_json::from_value::<CheckpointCandidate>(wire).is_err());
        if !pending_known {
            execution.miss_next_result(false);
        }
        let mut request = RestoreRequest::new(cut);
        request.input = Some(input("barrier"));
        let run = tokio::spawn(agent.resume(request).host(bindings).stream().collect());
        ranked(&ordering, 2).await;
        let state = ordering.snapshot();
        let observed = if pending_known {
            ExecutionOwner::Runtime
        } else {
            ExecutionOwner::AdmissionUnknown
        };
        assert_eq!(state.entries[0].owner, observed);
        assert_eq!(
            state.entries[0].operations[0].disposition,
            Some(EffectDisposition::UnknownEffect)
        );
        assert_eq!(state.entries[1].predecessors, [1]);
        assert_eq!(barrier.dispatches.load(Ordering::Relaxed), 0);
        assert!(
            !execution
                .events()
                .contains(&ExecutionEvent::GateReconcile(OperationId::new("retained")))
        );
        if before_claim {
            execution.resume_gate();
        }
        target.sent.notified().await;
        target.release.notify_one();
        let restored = tokio::time::timeout(Duration::from_secs(1), run)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(barrier.dispatches.load(Ordering::Relaxed), 1);
        assert_eq!(target.cleanups.load(Ordering::Relaxed), 1);
        assert_eq!(
            ordering.snapshot().entries[0].owner,
            ExecutionOwner::Settled
        );
        assert_eq!(restored.execution_obligations, []);
    }
}

#[tokio::test(start_paused = true)]
async fn cold_runtime_recovery_preserves_ready_retry_and_failed_replies() {
    for retry in [true, false] {
        let (agent, host, _) = fixture(true);
        host.checkpoints()
            .fault_next(BoundaryKind::Terminal, CutFault::Reject);
        let payload = vec![Content::Text("native correction".into())];
        let reply = if retry {
            CallReply::Retry {
                call: call("call", 0),
                source: RetryPromptSource::Policy,
                content: payload,
                annotations: BTreeMap::new(),
            }
        } else {
            CallReply::Return(ToolReturnPart {
                call: call("call", 0),
                disposition: CallDisposition::Failed(SafeFailure {
                    kind: ErrorKind::ToolOrExecution,
                    code: "fixture_failure".into(),
                    message: "The original target rejected the operation.".into(),
                    correlation: None,
                    retry_hint: None,
                    effect: None,
                }),
                content: payload,
                annotations: BTreeMap::new(),
            })
        };
        let reply = Arc::new(reply);
        let disposition = EffectDisposition::Terminal {
            outcome: TerminalEffectOutcome::Failed,
        };
        let target = TestInvocation::new(
            tool(call("call", 0), &["target"], "operation"),
            OrderingPolicy::Independent,
            move |_, _| {
                Box::pin(async move {
                    EffectEvidence {
                        disposition,
                        reply: Some(reply),
                    }
                })
            },
            || Box::pin(async {}),
        )
        .retain(now() + Duration::from_secs(30));
        let bindings = prepared_execution(
            host.checkpoint_bindings().0,
            Some(response("call", 1)),
            vec![target],
        );
        let original = agent.run(input("call")).host(bindings).await.unwrap();
        let before = original.checkpoint.latest_candidate().unwrap();
        let Some(Message::Request(expected)) = before.state().history.messages.last() else {
            panic!("expected the original typed reply");
        };
        let cut = host
            .checkpoints()
            .head(&original.public_history.scope)
            .unwrap();
        assert_eq!(cut.kind(), BoundaryKind::BeforeEffect);
        assert_eq!(
            cut.state().execution.entries[0].owner,
            ExecutionOwner::Runtime
        );
        let ordering = fresh_ordering(&original.public_history.scope);
        let bindings = host
            .successor_bindings(&cut)
            .unwrap()
            .0
            .with_thread_ordering(ordering.clone());
        let restored = agent
            .resume(RestoreRequest::new(cut))
            .host(bindings)
            .await
            .unwrap();
        let after = restored.checkpoint.latest_candidate().unwrap();
        assert!(
            after
                .state()
                .history
                .messages
                .iter()
                .any(|message| message == &Message::Request(expected.clone()))
        );
        let state = ordering.snapshot();
        assert_eq!(state.entries[0].owner, ExecutionOwner::Settled);
        assert_eq!(
            state.entries[0].operations[0].disposition,
            Some(disposition)
        );
        assert_eq!(restored.execution_obligations, []);
    }
}

#[tokio::test(start_paused = true)]
async fn cold_restore_after_gate_ack_without_a_send_marker_preserves_uncertainty() {
    let (agent, host, execution) = fixture(false);
    let ack = Arc::new(Notify::new());
    let admitted = ack.clone();
    let target = TestInvocation::new(
        tool(call("call", 0), &["target"], "operation"),
        OrderingPolicy::Independent,
        move |_, _| {
            // The permit has reached the invocation, but the native send and marker are absent.
            admitted.notify_one();
            Box::pin(std::future::pending())
        },
        || Box::pin(async {}),
    );
    let (bindings, cancel) = host.checkpoint_bindings();
    let bindings = prepared_execution(bindings, Some(response("call", 1)), vec![target]);
    let run = tokio::spawn(agent.run(input("call")).host(bindings).stream().collect());
    ack.notified().await;
    let [cut] = host
        .checkpoints()
        .retained()
        .try_into()
        .unwrap_or_else(|_| panic!("expected only the original BeforeEffect cut"));
    assert_eq!(cut.kind(), BoundaryKind::BeforeEffect);
    assert_eq!(
        execution.events(),
        [ExecutionEvent::Gate(OperationId::new("operation"))]
    );
    let ordering = fresh_ordering(&cut.state().history.scope);
    let bindings = host
        .successor_bindings(&cut)
        .unwrap()
        .0
        .with_thread_ordering(ordering.clone());
    let restored = agent
        .resume(RestoreRequest::new(cut))
        .host(bindings)
        .await
        .unwrap();
    assert!(matches!(
        latest_replies(&restored)[0].disposition,
        CallDisposition::Interrupted {
            effect: EffectDisposition::UnknownEffect,
            ..
        }
    ));
    assert!(matches!(
        restored.execution_obligations.as_slice(),
        [ExecutionObligation::UnownedUnknown(_)]
    ));
    assert_eq!(
        execution.events(),
        [
            ExecutionEvent::Gate(OperationId::new("operation")),
            ExecutionEvent::GateReconcile(OperationId::new("operation"))
        ]
    );
    cancel.cancel();
    run.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_duplicate_cannot_read_the_original_reply_after_reconcile_authority_is_revoked() {
    let (agent, host, execution) = fixture(false);
    let effect = tool(call("call", 0), &["target"], "private-result");
    let target = Arc::new(Target::default());
    let bindings = prepared_execution(
        host.checkpoint_bindings().0,
        Some(response("call", 1)),
        vec![invocation(
            effect.clone(),
            OrderingPolicy::Independent,
            &target,
            TargetMode::Immediate,
        )],
    );
    let original = agent.run(input("call")).host(bindings).await.unwrap();
    assert_eq!(
        latest_replies(&original)[0].content,
        [Content::Text("private-result".into())]
    );
    let queried = Arc::new(AtomicBool::new(false));
    let called = queried.clone();
    let bindings = RunBindings::new(
        successor(&original.public_history.scope),
        ModelBinding::new(Arc::new(TestModel::new()), EgressPolicy::LocalOnly),
        Arc::new(move |caller, action| {
            if let RunUse::Reconcile {
                admission,
                operation,
            } = action
            {
                assert_eq!(caller.principal, "test-host");
                assert_eq!(admission.scope, caller.history);
                assert_eq!(operation.as_str(), "private-result");
                called.store(true, Ordering::Relaxed);
                return false;
            }
            true
        }),
        CancellationToken::new(),
    )
    .with_thread_ordering(execution.ordering(&original.public_history.scope.thread_id))
    .with_effect_gate(execution.clone());
    let bindings = prepared_execution(
        bindings,
        Some(response("call", 1)),
        vec![invocation(
            effect,
            OrderingPolicy::Independent,
            &target,
            TargetMode::Immediate,
        )],
    );
    let denied = agent.run(input("duplicate")).host(bindings).await.unwrap();
    assert!(
        matches!(denied.outcome.disposition(), RunDisposition::Failed(error) if error.code == "execution_recovery_denied")
    );
    assert!(queried.load(Ordering::Relaxed));
    assert_eq!(latest_replies(&denied), []);
    assert_eq!(target.dispatches.load(Ordering::Relaxed), 1);
    assert_eq!(target.cleanups.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn batch_and_recovery_fold_distinct_targets_reusing_one_operation_id() {
    let (agent, host, execution) = fixture(false);
    host.checkpoints()
        .fault_next(BoundaryKind::Terminal, CutFault::Reject);
    let first = tool(call("call", 0), &["direct"], "shared-op");
    let mut second = tool(call("call", 0), &["remote"], "shared-op");
    second.target.surface = "another-target".into();
    let gate = execution.clone();
    let sent = EffectDisposition::Terminal {
        outcome: TerminalEffectOutcome::Succeeded,
    };
    let first = TestInvocation::new(
        first,
        OrderingPolicy::Independent,
        move |_, _| {
            gate.fault_gate(GateFault::Refuse);
            Box::pin(async move { EffectEvidence::operation(sent) })
        },
        || Box::pin(async {}),
    );
    let target = Arc::new(Target::default());
    let bindings = prepared_execution(
        host.checkpoint_bindings().0,
        Some(response("call", 1)),
        vec![
            first,
            invocation(
                second,
                OrderingPolicy::Independent,
                &target,
                TargetMode::Immediate,
            ),
        ],
    );
    let result = agent.run(input("call")).host(bindings).await.unwrap();
    let expected = CallDisposition::Interrupted {
        effect: sent,
        operations: vec![OperationId::new("shared-op")],
    };
    assert_eq!(latest_replies(&result)[0].disposition, expected);
    assert_eq!(target.dispatches.load(Ordering::Relaxed), 0);
    let cut = host
        .checkpoints()
        .head(&result.public_history.scope)
        .unwrap();
    assert_eq!(cut.kind(), BoundaryKind::BeforeEffect);
    let ordering = fresh_ordering(&result.public_history.scope);
    let bindings = host
        .successor_bindings(&cut)
        .unwrap()
        .0
        .with_thread_ordering(ordering.clone());
    let restored = agent
        .resume(RestoreRequest::new(cut))
        .host(bindings)
        .await
        .unwrap();
    assert_eq!(latest_replies(&restored)[0].disposition, expected);
    let state = ordering.snapshot();
    assert_eq!(state.entries[0].operations[0].disposition, Some(sent));
    assert_eq!(
        state.entries[1].operations[0].disposition,
        Some(EffectDisposition::NotDispatched)
    );
}

#[tokio::test(start_paused = true)]
async fn cold_restore_gets_open_foreground_receipts_before_closed_result_lookups() {
    let (agent, host, execution) = fixture(true);
    host.checkpoints()
        .fault_next(BoundaryKind::Terminal, CutFault::Reject);
    let targets: [_; 2] = std::array::from_fn(|_| Arc::new(Target::default()));
    let bindings = prepared_execution(
        host.checkpoint_bindings().0,
        Some(response("call", 2)),
        [0, 1]
            .into_iter()
            .zip(&targets)
            .map(|(ordinal, target)| {
                invocation(
                    tool(
                        call("call", ordinal),
                        &["target"],
                        &format!("operation-{ordinal}"),
                    ),
                    OrderingPolicy::Independent,
                    target,
                    TargetMode::Hold,
                )
                .retain(now())
            })
            .collect(),
    );
    let original = agent.run(input("call")).host(bindings).await.unwrap();
    for target in &targets {
        target.sent.notified().await;
    }
    let expected = latest_replies(&original);
    assert_eq!(expected.len(), 2);
    assert!(
        expected
            .iter()
            .all(|part| matches!(part.disposition, CallDisposition::Retained { .. }))
    );
    let cut = host
        .checkpoints()
        .head(&original.public_history.scope)
        .unwrap();
    assert_eq!(cut.kind(), BoundaryKind::BeforeEffect);
    let Some(owlagent_core::FrontierEvidence::Interrupted {
        completed_replies,
        unanswered,
        ..
    }) = &cut.state().history_evidence
    else {
        panic!("expected an open reply group");
    };
    assert_eq!(completed_replies, &[CallReply::Return(expected[0].clone())]);
    assert_eq!(unanswered.len(), 1);
    assert_eq!(unanswered[0].key, expected[1].call);
    assert!(cut.state().execution.entries[0].receipt.is_some());
    assert!(cut.state().execution.entries[1].receipt.is_none());

    execution.miss_next_result(true);
    let bindings = host
        .successor_bindings(&cut)
        .unwrap()
        .0
        .with_thread_ordering(fresh_ordering(&original.public_history.scope));
    let restored = agent
        .resume(RestoreRequest::new(cut))
        .host(bindings)
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_vec(&latest_replies(&restored)).unwrap(),
        serde_json::to_vec(&expected).unwrap()
    );
    for target in &targets {
        assert_eq!(target.dispatches.load(Ordering::Relaxed), 1);
        target.release.notify_one();
    }
    assert_eq!(
        execution.close(now() + Duration::from_secs(1)).await,
        CloseStatus::Closed
    );
}

#[derive(Default)]
struct ImageSink {
    attempts: AtomicUsize,
    published: std::sync::Mutex<HashMap<NativeImageKey, String>>,
    entered: Notify,
    hold_for_cancel: bool,
    lose_receipt: bool,
    uncertain_lookup: AtomicBool,
}

impl NativeImageSaver for ImageSink {
    fn status<'a>(
        &'a self,
        key: &'a NativeImageKey,
    ) -> owlagent_core::BoxFuture<'a, Result<NativeImageStatus, SafeFailure>> {
        Box::pin(async move {
            if self.uncertain_lookup.swap(false, Ordering::Relaxed) {
                return Ok(NativeImageStatus::Uncertain);
            }
            Ok(self
                .published
                .lock()
                .unwrap()
                .get(key)
                .cloned()
                .map_or(NativeImageStatus::Missing, NativeImageStatus::Confirmed))
        })
    }

    fn save<'a>(
        &'a self,
        key: &'a NativeImageKey,
        mime: &'a str,
        data: bytes::Bytes,
        cancel: CancellationToken,
    ) -> owlagent_core::BoxFuture<'a, Result<String, SafeFailure>> {
        Box::pin(async move {
            assert_eq!(mime, "image/png");
            assert_eq!(&data[..], b"test image payload");
            self.attempts.fetch_add(1, Ordering::Relaxed);
            self.entered.notify_one();
            if self.hold_for_cancel {
                cancel.cancelled().await;
                return Err(SafeFailure::new(
                    ErrorKind::ToolOrExecution,
                    "cancelled",
                    "Not published.",
                ));
            }
            let reference = format!("saved:{}", key.occurrence);
            self.published
                .lock()
                .unwrap()
                .insert(key.clone(), reference.clone());
            if self.lose_receipt {
                self.uncertain_lookup.store(true, Ordering::Relaxed);
                return Err(SafeFailure::new(
                    ErrorKind::ToolOrExecution,
                    "lost_receipt",
                    "Publication receipt lost.",
                ));
            }
            Ok(reference)
        })
    }
}

fn image_turn() -> Vec<owlagent_model::testing::Step> {
    image_turn_with_source(MediaSource::Bytes(owlagent_core::BytesValue::Inline(
        bytes::Bytes::from_static(b"test image payload"),
    )))
}

fn image_turn_with_source(source: MediaSource) -> Vec<owlagent_model::testing::Step> {
    use owlagent_model::{FinishReason, PartKind, PartValue, ProviderEvent, testing::Step};
    vec![
        Step::Emit(ProviderEvent::PartStart {
            id: 1,
            kind: PartKind::Text,
        }),
        Step::Emit(ProviderEvent::PartEnd {
            id: 1,
            value: Some(PartValue::Text("done".into())),
        }),
        Step::Emit(ProviderEvent::PartStart {
            id: 2,
            kind: PartKind::Media,
        }),
        Step::Emit(ProviderEvent::PartEnd {
            id: 2,
            value: Some(PartValue::Content(Content::Image {
                media_type: "image/png".into(),
                source,
                detail: None,
            })),
        }),
        Step::Emit(ProviderEvent::Finished {
            reason: FinishReason::Stop,
            safe_detail: None,
        }),
    ]
}

#[tokio::test]
async fn native_image_restore_after_output_rejection_reuses_the_original_response() {
    use owlagent_harness::composition::{OutputCandidate, OutputSchema};
    use owlagent_model::testing::ScriptedModel;

    let attempts = Arc::new(AtomicUsize::new(0));
    let validator = attempts.clone();
    let agent = AgentBuilder::new("images")
        .output(OutputContract::new(
            OutputSchema::Text,
            |value| match value {
                OutputCandidate::Text(text) => Ok(text),
                _ => panic!("text"),
            },
            move |_| {
                if validator.fetch_add(1, Ordering::Relaxed) == 0 {
                    Err(SafeFailure::new(
                        ErrorKind::OutputOrLimit,
                        "fixture_rejected",
                        "Rejected once.",
                    ))
                } else {
                    Ok(())
                }
            },
            |_| None,
        ))
        .max_output_retries(0)
        .unpriced()
        .build()
        .unwrap();
    let model = Arc::new(ScriptedModel::from_steps([image_turn()]));
    let host =
        TestHost::new(model.clone()).with_execution(Arc::new(TestExecution::default()), false);
    let sink = Arc::new(ImageSink::default());
    for kind in [BoundaryKind::Interrupted, BoundaryKind::Terminal] {
        host.checkpoints().fault_next(kind, CutFault::Reject);
    }
    let original = agent
        .run(input("draw"))
        .host(
            host.checkpoint_bindings()
                .0
                .with_native_image_saver(sink.clone()),
        )
        .await
        .unwrap();
    assert_ne!(original.outcome.disposition(), &RunDisposition::Completed);
    assert_eq!(sink.attempts.load(Ordering::Relaxed), 1);
    let scope = &original.public_history.scope;
    let cut = host.checkpoints().head(scope).unwrap();
    assert!(
        matches!(&cut.state().frontier, Frontier::BeforeEffect { effect } if matches!(effect.owner, EffectOwner::MediaSave { .. }))
    );
    let bindings = host
        .successor_bindings(&cut)
        .unwrap()
        .0
        .with_thread_ordering(fresh_ordering(scope))
        .with_native_image_saver(sink.clone());
    let restored = agent
        .resume(RestoreRequest::new(cut))
        .host(bindings)
        .await
        .unwrap();
    assert_eq!(restored.outcome.disposition(), &RunDisposition::Completed);
    assert_eq!(model.received().len(), 1);
    assert_eq!(sink.attempts.load(Ordering::Relaxed), 1);
    assert_eq!(attempts.load(Ordering::Relaxed), 2);
    let Message::Response(public) = restored.public_history.messages.last().unwrap() else {
        panic!("response")
    };
    assert_eq!(
        public.annotations["owlagent.native_images"],
        json!([{"occurrence":1,"reference":"saved:1"}])
    );
    let final_cut = host.checkpoints().head(scope).unwrap();
    let Message::Response(private) = final_cut.state().history.messages.last().unwrap() else {
        panic!("response")
    };
    assert_eq!(private.id, public.id);
    assert!(matches!(
        &private.parts[..],
        [
            ResponsePart::Content(Content::Text(_)),
            ResponsePart::Content(Content::Image { .. })
        ]
    ));
}

#[tokio::test]
async fn native_image_cancellation_drains_without_publication() {
    use owlagent_model::testing::ScriptedModel;
    let agent = AgentBuilder::new("images")
        .output(OutputContract::text())
        .unpriced()
        .build()
        .unwrap();
    let host = TestHost::new(Arc::new(ScriptedModel::from_steps([image_turn()])))
        .with_execution(Arc::new(TestExecution::default()), false);
    let sink = Arc::new(ImageSink {
        hold_for_cancel: true,
        ..ImageSink::default()
    });
    let (bindings, cancel) = host.checkpoint_bindings();
    let run = agent
        .run(input("draw"))
        .host(bindings.with_native_image_saver(sink.clone()));
    let control = async {
        sink.entered.notified().await;
        cancel.cancel();
    };
    let run = Box::pin(run);
    let (result, ()) =
        tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(run, control) })
            .await
            .unwrap();
    let result = result.unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Cancelled);
    assert_eq!(sink.attempts.load(Ordering::Relaxed), 1);
    assert_eq!(sink.published.lock().unwrap().len(), 0);
    assert_eq!(result.execution_obligations, []);
}

#[tokio::test]
async fn latest_native_image_terminal_restores_without_reverifying_the_completed_model() {
    use owlagent_model::testing::ScriptedModel;
    for lose_receipt in [false, true] {
        let agent = AgentBuilder::new("images")
            .output(OutputContract::text())
            .unpriced()
            .build()
            .unwrap();
        let model = Arc::new(ScriptedModel::from_steps([image_turn()]));
        let host =
            TestHost::new(model.clone()).with_execution(Arc::new(TestExecution::default()), false);
        let sink = Arc::new(ImageSink {
            lose_receipt,
            uncertain_lookup: AtomicBool::new(!lose_receipt),
            ..ImageSink::default()
        });
        let original = agent
            .run(input("draw"))
            .host(
                host.checkpoint_bindings()
                    .0
                    .with_native_image_saver(sink.clone()),
            )
            .await
            .unwrap();
        assert!(
            matches!(original.outcome.disposition(), RunDisposition::Failed(error)
            if error.code == "native_image_reconcile_required")
        );
        assert_eq!(
            sink.attempts.load(Ordering::Relaxed),
            usize::from(lose_receipt)
        );
        let scope = &original.public_history.scope;
        let head = host.checkpoints().head(scope).unwrap();
        assert_eq!(head.kind(), BoundaryKind::Terminal);
        assert!(head.state().unresolved_primary.is_none());
        let cut = Arc::new(
            serde_json::from_slice::<CheckpointCandidate>(&serde_json::to_vec(&*head).unwrap())
                .unwrap(),
        );
        let bind = || {
            host.successor_bindings(&cut)
                .unwrap()
                .0
                .with_thread_ordering(fresh_ordering(scope))
                .with_native_image_saver(sink.clone())
        };
        if lose_receipt {
            sink.uncertain_lookup.store(true, Ordering::Relaxed);
            let still_uncertain = agent
                .resume(RestoreRequest::new(cut.clone()))
                .host(bind())
                .await
                .unwrap();
            assert!(
                matches!(still_uncertain.outcome.disposition(), RunDisposition::Failed(error)
                if error.code == "native_image_reconcile_required")
            );
            assert_ne!(original.execution_obligations, []);
            assert_eq!(
                still_uncertain.execution_obligations,
                original.execution_obligations
            );
            assert_eq!(sink.attempts.load(Ordering::Relaxed), 1);
            assert_eq!(model.received().len(), 1);
        }
        let restored = agent
            .resume(RestoreRequest::new(cut.clone()))
            .host(bind())
            .await
            .unwrap();
        assert_eq!(restored.outcome.disposition(), &RunDisposition::Completed);
        assert_eq!(restored.output.as_deref(), Some("done"));
        assert_eq!(model.received().len(), 1);
        assert_eq!(sink.attempts.load(Ordering::Relaxed), 1);
        let Message::Response(response) = restored.public_history.messages.last().unwrap() else {
            panic!("response")
        };
        assert_eq!(
            response.annotations["owlagent.native_images"],
            json!([{"occurrence":1,"reference":"saved:1"}])
        );
    }
}

#[tokio::test]
async fn an_unsavable_image_leaves_no_model_or_saver_reconciliation_on_restore() {
    use owlagent_model::testing::ScriptedModel;
    let agent = AgentBuilder::new("images")
        .output(OutputContract::text())
        .unpriced()
        .build()
        .unwrap();
    let model = Arc::new(ScriptedModel::from_steps([
        image_turn_with_source(MediaSource::Url("https://example.test/image.png".into())),
        image_turn(),
    ]));
    let host =
        TestHost::new(model.clone()).with_execution(Arc::new(TestExecution::default()), false);
    let sink = Arc::new(ImageSink::default());
    let original = agent
        .run(input("url image"))
        .host(
            host.checkpoint_bindings()
                .0
                .with_native_image_saver(sink.clone()),
        )
        .await
        .unwrap();
    assert!(
        matches!(original.outcome.disposition(), RunDisposition::Failed(error)
        if error.code == "native_image_bytes_required")
    );
    assert_eq!(sink.attempts.load(Ordering::Relaxed), 0);
    assert_eq!(original.execution_obligations, []);
    let cut = host
        .checkpoints()
        .head(&original.public_history.scope)
        .unwrap();
    assert_eq!(cut.kind(), BoundaryKind::Terminal);
    assert!(cut.state().unresolved_primary.is_none());
    let bindings = host
        .successor_bindings(&cut)
        .unwrap()
        .0
        .with_native_image_saver(sink.clone());
    let mut restore = RestoreRequest::new(cut);
    restore.input = Some(input("inline image"));
    let restored = agent.resume(restore).host(bindings).await.unwrap();
    assert_eq!(restored.outcome.disposition(), &RunDisposition::Completed);
    assert_eq!(model.received().len(), 2);
    assert_eq!(sink.attempts.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn responses_sse_publishes_the_final_native_image_once() {
    use owlagent_model::{
        Support,
        adapters::{
            EndpointPolicy, StaticApiKey, TransportLimits,
            openai::{OpenAiResponses, ResponsesOptions},
        },
        testing::fixture_profile,
    };
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/responses", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut bytes = vec![0; 8192];
        let mut n = 0;
        while !String::from_utf8_lossy(&bytes[..n]).contains("image_generation") {
            let read = socket.read(&mut bytes[n..]).await.unwrap();
            assert_ne!(read, 0, "missing image declaration");
            n += read;
        }
        let image = json!({"type":"image_generation_call","id":"img1","status":"completed","result":"dGVzdCBpbWFnZSBwYXlsb2Fk","output_format":"png"});
        let mut body = String::new();
        for frame in [
            json!({"type":"response.created","response":{"id":"resp_1","status":"in_progress","output":[]}}),
            json!({"type":"response.output_item.done","output_index":0,"item":image}),
            json!({"type":"response.completed","response":{"id":"resp_1","status":"completed","output":[image,{"type":"message","id":"m1","status":"completed","role":"assistant","content":[{"type":"output_text","text":"drawn"}]}],"usage":{"input_tokens":4,"output_tokens":2}}}),
        ] {
            use std::fmt::Write as _;
            writeln!(body, "data: {frame}\n").unwrap();
        }
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        socket.write_all(response.as_bytes()).await.unwrap();
    });
    let mut profile = fixture_profile();
    profile.route.origin.adapter = "openai".into();
    profile.route.origin.api_family = "responses".into();
    profile.route.origin.account = Some("fixture".into());
    profile.capabilities.http = Support::Yes;
    profile.capabilities.native_tools = Support::Yes;
    profile.capabilities.native_tool_kinds = Some(["image_generation".into()].into());
    let model = OpenAiResponses::bind(
        profile,
        &url,
        ResponsesOptions::default(),
        &EndpointPolicy {
            allow_loopback_cleartext: true,
            private_network_access: owlagent_core::PrivateNetworkAccess::AllowLocal,
            ..Default::default()
        },
        TransportLimits::default(),
        Arc::new(
            StaticApiKey::new("fixture-key")
                .unwrap()
                .with_account("fixture"),
        ),
    )
    .unwrap();
    let host = TestHost::new(Arc::new(model))
        .with_local_network()
        .with_execution(Arc::new(TestExecution::default()), false);
    let sink = Arc::new(ImageSink::default());
    let agent = AgentBuilder::new("images")
        .capability(owlagent_harness::capability::NativeImageGenerationCapability)
        .unpriced()
        .build()
        .unwrap();
    let result = agent
        .run(input("draw"))
        .host(
            host.checkpoint_bindings()
                .0
                .allow_native_tool("image_generation")
                .with_native_image_saver(sink.clone()),
        )
        .await
        .unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
    assert_eq!(sink.attempts.load(Ordering::Relaxed), 1);
    server.await.unwrap();
}
