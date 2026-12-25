use std::time::Duration;

use owlagent_core::FrontierEvidence;
use owlagent_harness::{
    checkpoint::{BoundaryKind, CheckpointCandidate, Frontier, NextModel, RestoreRequest},
    testing::CutFault,
    tools::{OrderingPolicy, ThreadOrdering},
};
use owlagent_model::testing::StepBarrier;
use tokio::{sync::Notify, time::timeout};

use super::*;

#[derive(Default)]
struct Latch {
    started: Notify,
    release: Notify,
    calls: AtomicUsize,
}

fn latched(name: &str, ordering: OrderingPolicy, latch: &Arc<Latch>, retain: bool) -> Tool<()> {
    let mut declaration = ToolDeclaration::new(name, json!({"type":"object"}));
    declaration.ordering = ordering;
    declaration.transferable = retain;
    declaration.release_after = retain.then(|| Duration::from_secs(2));
    let latch = latch.clone();
    Tool::standalone(
        declaration,
        Ok::<Value, _>,
        None,
        move |_, _| {
            let latch = latch.clone();
            Box::pin(async move {
                latch.calls.fetch_add(1, Ordering::SeqCst);
                latch.started.notify_one();
                latch.release.notified().await;
                Ok(())
            })
        },
        |()| Ok(vec![Content::Text("actual completion".into())]),
    )
}

async fn started(latch: &Latch) {
    timeout(Duration::from_secs(1), latch.started.notified())
        .await
        .expect("the next eligible target starts");
}

pub(super) fn mixed(names: &[&str]) -> Vec<Step> {
    let mut turn = output_turn("original output");
    turn.pop();
    for (id, name) in (20..).zip(names) {
        turn.extend([call(id, name, false), close(id, &json!({}))]);
    }
    turn.push(finish(FinishReason::ToolRequest));
    turn
}

#[tokio::test(start_paused = true)]
async fn independent_group_drains_to_foreground_but_thread_barrier_waits_for_completion() {
    let retained = Arc::new(Latch::default());
    let sibling = Arc::new(Latch::default());
    let sequential = Arc::new(Latch::default());
    let barrier = Arc::new(Latch::default());
    let after = Arc::new(Latch::default());
    let builder = builder();
    #[cfg(feature = "otel")]
    let (builder, _provider, spans) = {
        use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
        use owlagent_harness::otel::{OtelConfig, TraceLevel};
        let spans = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(spans.clone())
            .build();
        let mut config = OtelConfig::default().with_tracer_provider(provider.clone());
        config.trace_level = Some(TraceLevel::Verbose);
        config
            .capture
            .tools
            .insert("tool/native/retained".into(), vec![]);
        (builder.otel(config), provider, spans)
    };
    let agent = builder
        .output(output_contract())
        .tool(latched(
            "retained",
            OrderingPolicy::Independent,
            &retained,
            true,
        ))
        .tool(latched(
            "sibling",
            OrderingPolicy::Independent,
            &sibling,
            false,
        ))
        .tool(latched(
            "sequential",
            OrderingPolicy::BatchSequential,
            &sequential,
            false,
        ))
        .tool(latched("barrier", OrderingPolicy::Barrier, &barrier, false))
        .tool(latched("after", OrderingPolicy::Independent, &after, false))
        .build()
        .unwrap();
    let host = TestHost::new(model([mixed(&[
        "retained",
        "sibling",
        "sequential",
        "barrier",
        "after",
    ])]))
    .with_execution(Arc::new(TestExecution::default()), true);
    let coordinate = async {
        started(&retained).await;
        started(&sibling).await;
        assert_eq!(sequential.calls.load(Ordering::SeqCst), 0);
        sibling.release.notify_one();
        tokio::time::advance(Duration::from_secs(2)).await;
        started(&sequential).await;
        #[cfg(feature = "otel")]
        assert!(
            spans.get_finished_spans().unwrap().iter().any(|span| {
                span.name == "execute_tool"
                    && span.attributes.contains(&opentelemetry::KeyValue::new(
                        "gen_ai.tool.name",
                        "tool/native/retained",
                    ))
            }),
            "the retained invocation is still held, but its foreground span closed at release"
        );
        assert_eq!(barrier.calls.load(Ordering::SeqCst), 0);
        sequential.release.notify_one();
        assert!(
            timeout(Duration::from_secs(1), barrier.started.notified())
                .await
                .is_err()
        );
        assert_eq!(after.calls.load(Ordering::SeqCst), 0);
        retained.release.notify_one();
        started(&barrier).await;
        assert_eq!(after.calls.load(Ordering::SeqCst), 0);
        barrier.release.notify_one();
        started(&after).await;
        after.release.notify_one();
    };
    let (result, ()) = tokio::join!(run(&agent, &host), coordinate);
    assert_eq!(result.output.as_deref(), Some("original output"));
    let replies = reply_group(&result, 0);
    assert!(matches!(
        disposition(&replies[1]),
        CallDisposition::Retained { .. }
    ));
    for reply in &replies[2..] {
        assert_eq!(disposition(reply), &CallDisposition::Returned);
    }
}

#[tokio::test]
async fn cold_mixed_before_effect_restore_closes_missing_output_without_replay() {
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
    let host = TestHost::new(model([mixed(&["work"]), output_turn("restored output")]))
        .with_execution(Arc::new(TestExecution::default()), false);
    host.checkpoints()
        .fault_next(BoundaryKind::Terminal, CutFault::Reject);
    let result = agent
        .run(
            (),
            input(),
            host.checkpoint_bindings().0,
            RunOverrides::default(),
        )
        .await
        .unwrap();
    let persisted = host.checkpoints().head(&result.history.scope).unwrap();
    assert_eq!(persisted.kind(), BoundaryKind::BeforeEffect);
    assert!(
        matches!(&persisted.state().history_evidence, Some(FrontierEvidence::Interrupted { unanswered, .. }) if unanswered[0].operations.is_empty())
    );
    let cut: CheckpointCandidate =
        serde_json::from_slice(&serde_json::to_vec(&persisted).unwrap()).unwrap();
    let bindings = host
        .successor_bindings(&cut)
        .unwrap()
        .0
        .with_thread_ordering(Arc::new(ThreadOrdering::new(
            cut.state().history.scope.thread_id.clone(),
            Arc::new(|_, _| true),
        )));
    let mut restore = RestoreRequest::new(Arc::new(cut));
    let input = steering_offer(
        "after-effect",
        owlagent_harness::steering::HandoffMode::Queued,
    )
    .input;
    let input_key = input.key.clone();
    restore.input = Some(input);
    let restored = agent
        .run_from((), restore, bindings, RunOverrides::default())
        .await
        .unwrap();
    assert_eq!(restored.output.as_deref(), Some("restored output"));
    let terminal = restored.checkpoint.latest_candidate().unwrap();
    let order: Vec<_> = terminal
        .state()
        .history
        .messages
        .iter()
        .filter_map(|message| match message {
            Message::Request(request) => Some(request.parts.iter()),
            Message::Response(_) => None,
        })
        .flatten()
        .filter_map(|part| match part {
            RequestPart::ToolReturn(_) => Some("reply"),
            RequestPart::UserInput { input, .. } if input == &input_key => Some("new input"),
            _ => None,
        })
        .collect();
    assert_eq!(order, ["reply", "reply", "new input", "reply"]);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        disposition(&reply_group(&restored, 0)[0]),
        &CallDisposition::Output(OutputSettlement::Suppressed)
    );
}

#[tokio::test]
async fn primary_after_output_retry_survives_checkpoint_round_trip() {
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
    let (mut paused, waiter) = StepBarrier::pair();
    let model = model([
        output_turn("invalid"),
        argument_turn("work", &json!({})),
        vec![Step::Pause(waiter)],
    ]);
    let host = TestHost::new(model).with_execution(Arc::new(TestExecution::default()), false);
    host.checkpoints()
        .fault_next(BoundaryKind::Terminal, CutFault::Reject);
    host.checkpoints()
        .fault_next(BoundaryKind::Interrupted, CutFault::Reject);
    let (bindings, cancel) = host.checkpoint_bindings();
    let (original, ()) = tokio::join!(
        agent.run((), input(), bindings, RunOverrides::default()),
        async {
            paused.arrived().await.unwrap();
            cancel.cancel();
        }
    );
    let original = original.unwrap();
    let cut = host.checkpoints().head(&original.history.scope).unwrap();
    assert!(matches!(
        cut.state().frontier,
        Frontier::ReadyForModel {
            reason: NextModel::Primary
        }
    ));
    assert_eq!(cut.state().retries, 1);
    assert_eq!(cut.state().step_ordinal, Some(2));
    let cut: CheckpointCandidate =
        serde_json::from_slice(&serde_json::to_vec(&cut).unwrap()).unwrap();
    let host = host.with_model(super::model([output_turn("done")]));
    let bindings = host.successor_bindings(&cut).unwrap().0;
    let restored = agent
        .run_from(
            (),
            RestoreRequest::new(Arc::new(cut)),
            bindings,
            RunOverrides::default(),
        )
        .await
        .unwrap();
    assert_eq!(restored.output.as_deref(), Some("done"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        host.evidence().admissions.last().unwrap().reason,
        NewGenerationReason::Primary
    );
}

#[tokio::test(start_paused = true)]
async fn lost_execution_owner_blocks_mixed_output_and_following_segment() {
    let retained = Arc::new(Latch::default());
    let calls = Arc::new(AtomicUsize::new(0));
    let mut next = ToolDeclaration::new("next", json!({"type":"object"}));
    next.ordering = OrderingPolicy::BatchSequential;
    let execution = Arc::new(TestExecution::default());
    let agent = builder()
        .output(output_contract())
        .tool(latched(
            "retained",
            OrderingPolicy::Independent,
            &retained,
            true,
        ))
        .tool(counting_tool(next, &calls, true))
        .build()
        .unwrap();
    let host = TestHost::new(model([mixed(&["retained", "next"])]))
        .with_execution(execution.clone(), true);
    let (result, ()) = tokio::join!(run(&agent, &host), async {
        started(&retained).await;
        execution.lose_supervision();
    });
    retained.release.notify_one();
    assert!(
        matches!(result.outcome.disposition(), RunDisposition::Failed(error) if error.code == "tool_effect_unresolved")
    );
    assert!(matches!(
        result.execution_obligations.as_slice(),
        [owlagent_harness::tools::ExecutionObligation::UnownedUnknown(_)]
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let replies = reply_group(&result, 0);
    assert_eq!(
        disposition(&replies[0]),
        &CallDisposition::Output(OutputSettlement::Suppressed)
    );
    assert!(matches!(
        disposition(&replies[1]),
        CallDisposition::Interrupted { .. }
    ));
    assert!(matches!(
        disposition(&replies[2]),
        CallDisposition::Skipped { .. }
    ));
}

#[tokio::test(start_paused = true)]
async fn ownership_is_rechecked_after_foreground_release_and_after_async_output_validation() {
    use owlagent_core::{HistoryScope, LineageId, ThreadId};
    use owlagent_harness::tools::ExecutionOwner;

    for while_validating in [false, true] {
        let original = Arc::new(Latch::default());
        let sibling = Arc::new(Latch::default());
        let validator = Arc::new(Latch::default());
        let output = OutputContract::with_async_validator(
            output_schema(),
            |_| Ok("candidate".to_owned()),
            {
                let validator = validator.clone();
                move |_| {
                    let validator = validator.clone();
                    Box::pin(async move {
                        validator.calls.fetch_add(1, Ordering::SeqCst);
                        validator.started.notify_one();
                        validator.release.notified().await;
                        Ok(())
                    })
                }
            },
            |_| None,
        );
        let agent = builder()
            .output(output)
            .tool(latched(
                "original",
                OrderingPolicy::Independent,
                &original,
                true,
            ))
            .tool(latched(
                "sibling",
                OrderingPolicy::BatchSequential,
                &sibling,
                false,
            ))
            .build()
            .unwrap();
        let execution = Arc::new(TestExecution::default());
        let host = TestHost::new(model([mixed(&["original", "sibling"])]))
            .with_execution(execution.clone(), true);
        let scope = HistoryScope {
            thread_id: ThreadId::new("receipt-loss"),
            lineage_id: LineageId::new("receipt-loss"),
        };
        let ordering = execution.ordering(&scope.thread_id);
        let bindings = host.thread_bindings(&scope).0;
        let coordinate = async {
            started(&original).await;
            tokio::time::advance(Duration::from_secs(2)).await;
            started(&sibling).await;
            let receipt = ordering.snapshot().entries[0]
                .receipt
                .clone()
                .expect("the sequential wait follows the frozen receipt");
            if while_validating {
                sibling.release.notify_one();
                started(&validator).await;
            }
            execution.lose_leases();
            original.release.notify_one();
            for _ in 0..100 {
                if ordering.snapshot().entries[0].owner == ExecutionOwner::Unowned {
                    break;
                }
                tokio::task::yield_now().await;
            }
            let after = &ordering.snapshot().entries[0];
            assert_eq!(after.owner, ExecutionOwner::Unowned);
            assert_eq!(after.receipt.as_ref(), Some(&receipt));
            if while_validating {
                validator.release.notify_one();
            } else {
                sibling.release.notify_one();
            }
            receipt
        };
        let (result, receipt) = tokio::join!(
            agent.run((), input(), bindings, RunOverrides::default()),
            coordinate
        );
        let result = result.unwrap();
        assert!(
            matches!(result.outcome.disposition(), RunDisposition::Failed(error) if error.code == "tool_effect_unresolved")
        );
        assert_eq!(
            validator.calls.load(Ordering::SeqCst),
            usize::from(while_validating)
        );
        let replies = reply_group(&result, 0);
        assert_eq!(
            disposition(&replies[0]),
            &CallDisposition::Output(OutputSettlement::Suppressed)
        );
        assert!(
            matches!(disposition(&replies[1]), CallDisposition::Retained { execution_id } if execution_id == &receipt.execution)
        );
        assert_eq!(disposition(&replies[2]), &CallDisposition::Returned);
    }
}

fn steering_offer(
    name: &str,
    mode: owlagent_harness::steering::HandoffMode,
) -> owlagent_harness::steering::SteeringAdmission {
    let mut input = input();
    input.key.input_id = InputId::new(name);
    owlagent_harness::steering::SteeringAdmission {
        input,
        mode,
        submission_id: owlagent_core::SubmissionId::new(name),
    }
}

#[tokio::test]
async fn steering_during_output_tool_validation_suppresses_before_reply_group_closes() {
    use owlagent_harness::steering::{HandoffAction, HandoffMode, SteeringOptions};
    use tokio::sync::oneshot;

    for steer in [false, true] {
        let (arrived, observed) = oneshot::channel();
        let (release, released) = oneshot::channel();
        let latch = std::sync::Mutex::new(Some((arrived, released)));
        let output = OutputContract::with_async_validator(
            output_schema(),
            |candidate| match candidate {
                OutputCandidate::Tool { arguments, .. } => {
                    Ok(arguments["answer"].as_str().unwrap().to_owned())
                }
                _ => unreachable!(),
            },
            move |_| {
                let pair = latch.lock().unwrap().take();
                Box::pin(async move {
                    if let Some((arrived, released)) = pair {
                        arrived.send(()).unwrap();
                        released.await.unwrap();
                    }
                    Ok(())
                })
            },
            |_| None,
        );
        let agent = builder().output(output).build().unwrap();
        let host = TestHost::new(model([output_turn("old"), output_turn("new")]));
        let stream = agent.stream((), input(), host.bindings().0, RunOverrides::default());
        let handle = stream.steering();
        let task = tokio::spawn(stream.collect());
        observed.await.unwrap();
        let offer = steering_offer("output-fence", HandoffMode::Queued);
        if steer {
            let receipt = handle
                .submit(offer.clone(), SteeringOptions::default(), |_| Ok(()))
                .await
                .unwrap();
            assert_eq!(receipt.action, HandoffAction::Queue);
        }
        release.send(()).unwrap();
        let result = task.await.unwrap().unwrap();
        let group = reply_group(&result, 0);
        assert_eq!(
            disposition(&group[0]),
            &CallDisposition::Output(if steer {
                OutputSettlement::Suppressed
            } else {
                OutputSettlement::Selected
            })
        );
        if steer {
            assert!(
                matches!(&group[1], RequestPart::UserInput { input, .. } if input == &offer.input.key)
            );
        } else {
            assert_eq!(
                handle
                    .submit(offer, SteeringOptions::default(), |_| panic!(
                        "closed guard"
                    ))
                    .await
                    .unwrap_err()
                    .code,
                "run_not_active"
            );
        }
        assert_eq!(
            result.output.as_deref(),
            Some(if steer { "new" } else { "old" })
        );
    }
}

#[tokio::test(start_paused = true)]
async fn release_wait_does_not_cancel_and_does_not_carry_to_the_next_batch() {
    use owlagent_harness::steering::{HandoffAction, HandoffMode, SteeringOptions};

    let old = Arc::new(Latch::default());
    let next = Arc::new(Latch::default());
    let runtime = Arc::new(TestExecution::default());
    let agent = builder()
        .output(output_contract())
        .tool(latched("old", OrderingPolicy::Independent, &old, true))
        .tool(latched("next", OrderingPolicy::Independent, &next, true))
        .build()
        .unwrap();
    let model = model([mixed(&["old"]), mixed(&["next"])]);
    let host = TestHost::new(model.clone()).with_execution(runtime, true);
    let stream = agent.stream((), input(), host.bindings().0, RunOverrides::default());
    let handle = stream.steering();
    let task = tokio::spawn(stream.collect());
    started(&old).await;
    let receipt = handle
        .submit(
            steering_offer("release", HandoffMode::StrictPreempt),
            SteeringOptions::default(),
            |_| Ok(()),
        )
        .await
        .unwrap();
    assert_eq!(receipt.action, HandoffAction::ReleaseWait);
    started(&next).await;
    assert!(!task.is_finished());
    next.release.notify_one();
    let result = task.await.unwrap().unwrap();
    assert_eq!(model.received().len(), 2);
    assert_eq!(old.calls.load(Ordering::SeqCst), 1);
    assert_eq!(next.calls.load(Ordering::SeqCst), 1);
    assert!(matches!(
        disposition(&reply_group(&result, 0)[1]),
        CallDisposition::Retained { .. }
    ));
    assert_eq!(
        disposition(&reply_group(&result, 1)[1]),
        &CallDisposition::Returned
    );
    old.release.notify_one();
}

type HookLatch = std::sync::Mutex<
    Option<(
        tokio::sync::oneshot::Sender<()>,
        tokio::sync::oneshot::Receiver<()>,
    )>,
>;

struct ResponseLatch {
    wait: HookLatch,
    exit: HookLatch,
    exits: AtomicUsize,
    id: owlagent_harness::capability::CapabilityId,
}

impl owlagent_harness::capability::Capability for ResponseLatch {
    fn id(&self) -> &owlagent_harness::capability::CapabilityId {
        &self.id
    }

    fn on_model_response<'a>(
        &'a self,
        _: owlagent_harness::run::AgentContext<'a>,
        _: &'a owlagent_harness::run::ModelResponseFacts,
    ) -> owlagent_model::ModelFuture<'a, Result<(), SafeFailure>> {
        let wait = self.wait.lock().unwrap().take();
        Box::pin(async move {
            if let Some((arrived, release)) = wait {
                arrived.send(()).unwrap();
                let _ = release.await;
            }
            Ok(())
        })
    }

    fn on_attempt_exit<'a>(
        &'a self,
        _: owlagent_harness::run::AgentContext<'a>,
        _: &'a owlagent_harness::run::AttemptFacts,
    ) -> owlagent_model::ModelFuture<'a, Result<(), SafeFailure>> {
        self.exits.fetch_add(1, Ordering::SeqCst);
        let exit = self.exit.lock().unwrap().take();
        Box::pin(async move {
            if let Some((arrived, release)) = exit {
                arrived.send(()).unwrap();
                release.await.unwrap();
            }
            Ok(())
        })
    }
}

#[tokio::test]
async fn preempt_and_response_commit_order_tool_dispatch() {
    use owlagent_harness::steering::{HandoffAction, HandoffMode, SteeringOptions};
    use tokio::sync::oneshot;

    for preempt_wins in [true, false] {
        let (arrived, observed) = oneshot::channel();
        let (release, released) = oneshot::channel();
        let (exit_started, exiting) = oneshot::channel();
        let (finish_exit, wait_to_finish) = oneshot::channel();
        let capability = Arc::new(ResponseLatch {
            wait: std::sync::Mutex::new(Some((arrived, released))),
            exit: std::sync::Mutex::new(preempt_wins.then_some((exit_started, wait_to_finish))),
            exits: AtomicUsize::new(0),
            id: owlagent_harness::capability::CapabilityId::new("response-latch"),
        });
        let tool = Arc::new(Latch::default());
        let agent = builder()
            .output(output_contract())
            .capability(capability.clone())
            .tool(latched("first", OrderingPolicy::Independent, &tool, true))
            .build()
            .unwrap();
        let host = TestHost::new(model([mixed(&["first"]), output_turn("new")]))
            .with_execution(Arc::new(TestExecution::default()), true);
        let stream = agent.stream((), input(), host.bindings().0, RunOverrides::default());
        let handle = stream.steering();
        let task = tokio::spawn(stream.collect());
        observed.await.unwrap();
        let steering = steering_offer("response", HandoffMode::StrictPreempt);
        if preempt_wins {
            let receipt = handle
                .submit(steering, SteeringOptions::default(), |_| Ok(()))
                .await
                .unwrap();
            assert_eq!(receipt.action, HandoffAction::CancelAttempt);
            drop(release);
            exiting.await.unwrap();
            let joined = handle
                .submit(
                    steering_offer("during-exit", HandoffMode::StrictPreempt),
                    SteeringOptions::default(),
                    |_| Ok(()),
                )
                .await
                .unwrap();
            assert_eq!(joined.action, HandoffAction::Join);
            assert_eq!(joined.position, receipt.position + 1);
            finish_exit.send(()).unwrap();
        } else {
            release.send(()).unwrap();
            started(&tool).await;
            let receipt = handle
                .submit(steering, SteeringOptions::default(), |_| Ok(()))
                .await
                .unwrap();
            assert_eq!(receipt.action, HandoffAction::ReleaseWait);
        }
        let result = task.await.unwrap().unwrap();
        assert_eq!(result.output.as_deref(), Some("new"));
        assert_eq!(
            tool.calls.load(Ordering::SeqCst),
            usize::from(!preempt_wins)
        );
        assert_eq!(capability.exits.load(Ordering::SeqCst), 2);
        tool.release.notify_one();
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "the same cut exercises both failed claims and a committed cold restore"
)]
async fn detached_withdrawal_preserves_neighbor_and_tool_reply_while_removing_media() {
    use owlagent_core::{BytesValue, CutId, MediaSource, SubmissionId};
    use owlagent_harness::{
        checkpoint::Publication,
        steering::{DeliveryEvidence, HandoffMode, SteeringOptions},
        testing::BlobFault,
    };
    use owlagent_model::{DispatchError, DispatchFailure, Support, testing::Turn};
    use owlagent_storage::{
        StoreError,
        state::{PinId, StateBlobStore},
    };

    let (mut barrier, waiter) = StepBarrier::pair();
    let mut first = argument_turn("work", &json!({}));
    first.insert(first.len() - 1, Step::Pause(waiter));
    let mut profile = owlagent_model::testing::fixture_profile();
    profile.capabilities.media_bytes = Support::Yes;
    profile.capabilities.image_mime = Some(["image/png".into()].into());
    let model = Arc::new(
        ScriptedModel::new([
            first.into(),
            Turn::Reject(DispatchError {
                cause: None,
                failure: Box::new(failure("not_dispatched")),
                disposition: DispatchFailure::NeverStarted,
            }),
        ])
        .with_profile(profile.clone()),
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let agent = builder()
        .tool(counting_tool(
            ToolDeclaration::new("work", json!({"type":"object"})),
            &calls,
            true,
        ))
        .build()
        .unwrap();
    let host = TestHost::new(model).with_execution(Arc::new(TestExecution::default()), false);
    let checkpoints = host.checkpoints();
    checkpoints.fault_next(BoundaryKind::Terminal, CutFault::Reject);
    checkpoints.fault_next(BoundaryKind::Interrupted, CutFault::Reject);
    let bindings = host.checkpoint_bindings().0;
    let writer = bindings.identity().clone();
    let stream = agent.stream((), input(), bindings, RunOverrides::default());
    let handle = stream.steering();
    let task = tokio::spawn(stream.collect());
    barrier.arrived().await.unwrap();
    let mut removal = steering_offer("withdraw", HandoffMode::Queued);
    removal.input.content.push(Content::Image {
        media_type: "image/png".into(),
        source: MediaSource::Bytes(BytesValue::Inline("private bytes".into())),
        detail: None,
    });
    let mut neighbor = steering_offer("neighbor", HandoffMode::Queued);
    neighbor.input.content.push(Content::Image {
        media_type: "image/png".into(),
        source: MediaSource::Bytes(BytesValue::Inline("different retained bytes".into())),
        detail: None,
    });
    let target = handle
        .submit(removal.clone(), SteeringOptions::default(), |record| {
            checkpoints.accept_steering(&writer, record)
        })
        .await
        .unwrap();
    let other = handle
        .submit(neighbor, SteeringOptions::default(), |record| {
            checkpoints.accept_steering(&writer, record)
        })
        .await
        .unwrap();
    barrier.release();
    let result = task.await.unwrap().unwrap();
    assert!(matches!(
        result.outcome.disposition(),
        RunDisposition::Failed(_)
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let cut = checkpoints.head(&writer.history).unwrap();
    assert_eq!(cut.kind(), BoundaryKind::ReadyForModel);
    assert_eq!(cut.refs().len(), 2);
    let successor = host.thread_bindings(&writer.history).0.identity().clone();
    let (proof, selection) = checkpoints
        .prove_withdrawal(&cut, &target.input, &successor)
        .unwrap();
    let withdrawal = cut
        .without_input(
            &target.input,
            proof,
            &selection,
            CutId::new("withdraw-detached"),
            1,
        )
        .unwrap();
    assert_eq!(withdrawal.cut().refs().len(), 1);
    assert!(cut.incorporated_inputs().contains(&target.input));
    assert!(
        !withdrawal
            .cut()
            .incorporated_inputs()
            .contains(&target.input)
    );
    let Some(Message::Request(merged)) = withdrawal.cut().state().history.messages.last() else {
        panic!("reply group")
    };
    assert!(
        matches!(merged.parts.as_slice(), [RequestPart::ToolReturn(reply), RequestPart::UserInput { input, .. }] if reply.disposition == CallDisposition::Returned && input == &other.input)
    );
    assert_eq!(
        checkpoints.head(&writer.history).unwrap().cut_id(),
        cut.cut_id()
    );
    let store = checkpoints.blobs();
    let offer_count = checkpoints.offers().len();
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    let contender = || {
        withdrawal
            .clone()
            .claim(checkpoints.as_ref(), Some(store.as_ref()), deadline)
    };
    let pin = |cut: &CutId| PinId::new(format!("owlagent.checkpoint:{}", cut.as_str()));
    let successor_pin = pin(withdrawal.cut().cut_id());
    let pin_is_live = || {
        assert!(
            !store
                .retired()
                .iter()
                .any(|retired| retired == successor_pin.as_str())
        );
    };
    for fault in [BlobFault::Corrupt, BlobFault::Load(StoreError::Denied)] {
        store.fault_next(fault);
        let publication = contender().await;
        assert!(
            matches!(&publication, Publication::Unknown(failure) if failure.code == "checkpoint_blob_failed"),
            "{fault:?}: {publication:?}"
        );
        assert_eq!(checkpoints.offers().len(), offer_count);
        assert_eq!(
            checkpoints.head(&writer.history).unwrap().cut_id(),
            cut.cut_id()
        );
        assert!(
            checkpoints
                .prove_withdrawal(&cut, &target.input, &successor)
                .is_ok()
        );
        pin_is_live();
    }
    let cold: CheckpointCandidate =
        serde_json::from_slice(&serde_json::to_vec(withdrawal.cut()).unwrap()).unwrap();
    checkpoints.fault_next(BoundaryKind::ReadyForModel, CutFault::Pause);
    let (committed, ()) = tokio::join!(contender(), async {
        timeout(Duration::from_secs(2), checkpoints.wait_for_pause())
            .await
            .unwrap();
        store.fault_next(BlobFault::Load(StoreError::Denied));
        assert!(
            matches!(contender().await, Publication::Unknown(failure) if failure.code == "checkpoint_blob_failed")
        );
        assert_eq!(checkpoints.offers().len(), offer_count + 1);
        pin_is_live();
        checkpoints.resume_publish();
    });
    assert!(matches!(committed, Publication::Committed(_)));
    store.fault_next(BlobFault::Load(StoreError::Denied));
    assert_eq!(contender().await, committed);
    assert_eq!(checkpoints.offers().len(), offer_count + 1);
    pin_is_live();
    store.release_pin(&pin(cut.cut_id())).await.unwrap();
    store.sweep_unreferenced().await.unwrap();
    let removed = cut
        .refs()
        .iter()
        .find(|reference| !cold.refs().contains(reference))
        .unwrap();
    assert_eq!(store.load(removed).await, Err(StoreError::Unavailable));
    assert_eq!(
        store.load(&cold.refs()[0]).await.unwrap().as_ref(),
        b"different retained bytes"
    );
    let (mut opened, waiter) = StepBarrier::pair();
    let next = std::iter::once(Step::Pause(waiter))
        .chain(text("restored"))
        .collect();
    let host = host.with_model(Arc::new(
        ScriptedModel::from_steps([next]).with_profile(profile),
    ));
    let bindings = host.successor_bindings(&cold).unwrap().0;
    let stream = agent.stream_from(
        (),
        RestoreRequest::new(Arc::new(cold)),
        bindings,
        RunOverrides::default(),
    );
    let steering = stream.steering();
    let run = tokio::spawn(stream.collect());
    timeout(Duration::from_secs(2), opened.arrived())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        steering.delivery(&target.input.source, &target.submission_id),
        DeliveryEvidence::Incorporated(target.clone())
    );
    removal.submission_id = SubmissionId::new("new-submission-for-removed-input");
    assert!(
        steering
            .submit(removal, SteeringOptions::default(), |_| panic!(
                "withdrawal must fence another submission"
            ))
            .await
            .is_err()
    );
    opened.release();
    assert_eq!(
        run.await.unwrap().unwrap().output.as_deref(),
        Some("restored")
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn accepted_tool_response_resets_primary_recovery_streak() {
    use owlagent_harness::run::ModelRecoveryPolicy;
    use owlagent_model::{
        DispatchError, DispatchFailure, PrimaryFailureCause, PrimaryFailureKind, testing::Turn,
    };

    let timeout = || {
        Turn::Reject(DispatchError {
            cause: Some(PrimaryFailureCause::new(PrimaryFailureKind::Timeout)),
            failure: Box::new(failure("timeout")),
            disposition: DispatchFailure::NeverStarted,
        })
    };
    let calls = Arc::new(AtomicUsize::new(0));
    let agent = builder()
        .tool(counting_tool(
            ToolDeclaration::new("work", json!({"type":"object"})),
            &calls,
            true,
        ))
        .build()
        .unwrap();
    let model = Arc::new(ScriptedModel::new([
        timeout(),
        argument_turn("work", &json!({})).into(),
        timeout(),
        text("finished").into(),
    ]));
    let host = TestHost::new(model).with_execution(Arc::new(TestExecution::default()), false);
    let bindings = host
        .bindings()
        .0
        .with_model_recovery(Some(ModelRecoveryPolicy {
            max_attempts: 2,
            ..Default::default()
        }));
    let result = agent
        .run((), input(), bindings, RunOverrides::default())
        .await
        .unwrap();
    assert_eq!(result.output.as_deref(), Some("finished"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let reasons: Vec<_> = host
        .evidence()
        .admissions
        .iter()
        .map(|request| request.reason)
        .collect();
    assert_eq!(
        reasons,
        [
            NewGenerationReason::Primary,
            NewGenerationReason::Recovery,
            NewGenerationReason::Primary,
            NewGenerationReason::Recovery
        ]
    );
}
