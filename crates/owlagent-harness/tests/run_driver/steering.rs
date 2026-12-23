use super::*;
use owlagent_core::SubmissionId;
use owlagent_harness::{
    run::ModelRecoveryPolicy,
    steering::{DeliveryEvidence, HandoffAction, HandoffMode, SteeringAdmission, SteeringOptions},
    testing::TestExecution,
};
use owlagent_model::{PrimaryFailureCause, PrimaryFailureKind};
use tokio::sync::oneshot;

pub(super) fn offer(name: &str, mode: HandoffMode) -> SteeringAdmission {
    SteeringAdmission {
        input: RunInput {
            key: InputKey {
                source: InputSource::new("test"),
                input_id: InputId::new(name),
            },
            content: vec![Content::Text(name.into())],
        },
        submission_id: SubmissionId::new(name),
        mode,
    }
}

fn turn(value: &str, reason: FinishReason) -> Vec<Step> {
    text(value).into_iter().chain([finish(reason)]).collect()
}

#[tokio::test]
async fn streaming_preempt_retains_usage_and_incorporates_the_input_once() {
    let (mut pause, waiter) = StepBarrier::pair();
    let first = text("prefix")
        .into_iter()
        .chain([
            Step::Emit(ModelStreamEvent::Usage(usage(1, Some(7), Some(2)))),
            Step::Pause(waiter),
            finish(FinishReason::Stop),
        ])
        .collect();
    let second = text("replacement")
        .into_iter()
        .chain([
            Step::Emit(ModelStreamEvent::Usage(usage(1, Some(3), Some(1)))),
            finish(FinishReason::Stop),
        ])
        .collect();
    let model = Arc::new(ScriptedModel::from_steps([first, second]));
    let host =
        TestHost::new(model.clone()).with_execution(Arc::new(TestExecution::default()), true);
    let stream = text_agent().stream((), input(), host.bindings().0, RunOverrides::default());
    let handle = stream.steering();
    assert!(model.received().is_empty());
    let task = tokio::spawn(drain(stream));
    pause.arrived().await.unwrap();
    let steering = offer("preempt", HandoffMode::StrictPreempt);
    let receipt = handle
        .submit(steering.clone(), SteeringOptions::default(), |_| Ok(()))
        .await
        .unwrap();
    assert_eq!(receipt.action, HandoffAction::CancelAttempt);
    let (_, result) = task.await.unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
    assert_eq!(result.output.as_deref(), Some("replacement"));
    assert_eq!(result.usage.tokens.input_tokens, Some(10));
    assert_eq!(model.received().len(), 2);
    assert_eq!(
        handle.delivery(&receipt.input.source, &receipt.submission_id),
        DeliveryEvidence::Incorporated(receipt.clone())
    );
    let again = handle
        .submit(steering, SteeringOptions::default(), |_| {
            panic!("recorded admission must not rerun the guard")
        })
        .await
        .unwrap();
    assert_eq!(again, receipt);
}

#[tokio::test]
async fn plain_validator_fence_orders_acceptance_and_terminal_close() {
    for submit_before_close in [true, false] {
        let (arrived, observed) = oneshot::channel();
        let (release, released) = oneshot::channel();
        let latch = Mutex::new(Some((arrived, released)));
        let output = OutputContract::with_async_validator(
            OutputSchema::Text,
            |candidate| match candidate {
                OutputCandidate::Text(text) => Ok(text),
                _ => unreachable!("text output"),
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
        let agent = HarnessBuilder::new("validator-fence")
            .output(output)
            .cost_policy(ModelCostPolicy::Disabled)
            .build()
            .unwrap();
        let model = Arc::new(ScriptedModel::from_steps([
            turn("first", FinishReason::Stop),
            turn("second", FinishReason::Stop),
        ]));
        let host = TestHost::new(model.clone());
        let stream = agent.stream((), input(), host.bindings().0, RunOverrides::default());
        let handle = stream.steering();
        let task = tokio::spawn(drain(stream));
        observed.await.unwrap();
        let steering = offer("validation", HandoffMode::Queued);
        if submit_before_close {
            assert_eq!(
                handle
                    .submit(steering.clone(), SteeringOptions::default(), |_| Ok(()))
                    .await
                    .unwrap()
                    .action,
                HandoffAction::Queue
            );
        }
        release.send(()).unwrap();
        let (_, result) = task.await.unwrap();
        if !submit_before_close {
            assert_eq!(
                handle
                    .submit(steering, SteeringOptions::default(), |_| panic!(
                        "closed guard"
                    ))
                    .await
                    .unwrap_err()
                    .code,
                "run_not_active"
            );
        }
        assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
        assert_eq!(
            result.output.as_deref(),
            Some(if submit_before_close {
                "second"
            } else {
                "first"
            })
        );
        assert_eq!(model.received().len(), 1 + usize::from(submit_before_close));
    }
}

fn timeout_turn(dispatch: DispatchFailure) -> Turn {
    Turn::Reject(DispatchError {
        cause: Some(PrimaryFailureCause::new(PrimaryFailureKind::Timeout)),
        failure: Box::new(error("primary_timeout", ErrorKind::ModelOrTransport)),
        disposition: dispatch,
    })
}

#[tokio::test(start_paused = true)]
async fn recovery_defaults_closed_and_shares_streak_with_output_limit() {
    for (policy, expected) in [(None, 1), (Some(1), 1), (Some(3), 3), (Some(4), 4)] {
        let model = Arc::new(ScriptedModel::new([
            timeout_turn(DispatchFailure::NeverStarted),
            turn("truncated", FinishReason::OutputLimit).into(),
            timeout_turn(DispatchFailure::NeverStarted),
            turn("accepted", FinishReason::Stop).into(),
        ]));
        let host = TestHost::new(model.clone());
        let bindings = host
            .checkpoint_bindings()
            .0
            .with_host_configuration(HostConfiguration {
                required_boundaries: [BoundaryKind::ReadyForModel].into_iter().collect(),
                ..Default::default()
            })
            .with_model_recovery(policy.map(|max_attempts| ModelRecoveryPolicy {
                max_attempts,
                retry_output_limit: true,
                ..Default::default()
            }));
        let (events, result) =
            drain(text_agent().stream((), input(), bindings, RunOverrides::default())).await;
        assert_eq!(model.received().len(), expected);
        let cuts = host.checkpoints().retained();
        assert_eq!(
            cuts.iter()
                .filter(|cut| matches!(
                    cut.state().frontier,
                    Frontier::ReadyForModel {
                        reason: owlagent_harness::checkpoint::NextModel::Recovery
                    }
                ))
                .count(),
            expected - 1
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(
                    event,
                    HarnessObservation::Recovery {
                        reason: NewGenerationReason::Recovery,
                        ..
                    }
                ))
                .count(),
            expected - 1
        );
        if expected == 4 {
            assert_eq!(result.output.as_deref(), Some("accepted"));
        } else {
            assert_eq!(failed(&result).code, "primary_timeout");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn recovery_ready_cut_restores_a_recovery_admission_without_reoffering_input() {
    use owlagent_harness::checkpoint::{CheckpointCandidate, NextModel, RestoreRequest};

    let (mut pause, waiter) = StepBarrier::pair();
    let model = Arc::new(ScriptedModel::new([
        timeout_turn(DispatchFailure::NeverStarted),
        vec![Step::Pause(waiter)].into(),
    ]));
    let host = TestHost::new(model.clone());
    let checkpoints = host.checkpoints();
    checkpoints.fault_next(BoundaryKind::Interrupted, CutFault::Reject);
    checkpoints.fault_next(BoundaryKind::Terminal, CutFault::Reject);
    let (bindings, cancellation) = host.checkpoint_bindings();
    let bindings = bindings.with_model_recovery(Some(ModelRecoveryPolicy::default()));
    let agent = text_agent();
    let ((_, failed), ()) = tokio::join!(
        drain(agent.stream((), input(), bindings, RunOverrides::default())),
        async {
            pause.arrived().await.unwrap();
            cancellation.cancel();
        },
    );
    let cut = checkpoints.head(&failed.history.scope).unwrap();
    assert!(matches!(
        cut.state().frontier,
        Frontier::ReadyForModel {
            reason: NextModel::Recovery
        }
    ));
    let cold: CheckpointCandidate =
        serde_json::from_slice(&serde_json::to_vec(&*cut).unwrap()).unwrap();
    let model = Arc::new(ScriptedModel::from_steps([turn(
        "restored",
        FinishReason::Stop,
    )]));
    let host = host.with_model(model.clone());
    let bindings = host.successor_bindings(&cold).unwrap().0;
    let restored = agent
        .run_from(
            (),
            RestoreRequest::new(Arc::new(cold)),
            bindings,
            RunOverrides::default(),
        )
        .await
        .unwrap();
    assert_eq!(restored.output.as_deref(), Some("restored"));
    assert_eq!(
        host.evidence().admissions.last().unwrap().reason,
        NewGenerationReason::Recovery
    );
    assert_eq!(model.received().len(), 1);
    assert_eq!(
        restored
            .history
            .messages
            .iter()
            .filter_map(|message| match message {
                Message::Request(request) => Some(request.parts.iter()),
                Message::Response(_) => None,
            })
            .flatten()
            .filter(|part| matches!(part, RequestPart::UserInput { .. }))
            .count(),
        1
    );
}

#[tokio::test(start_paused = true)]
async fn uncertainty_does_not_authorize_a_second_dispatch() {
    let model = Arc::new(ScriptedModel::new([
        timeout_turn(DispatchFailure::Uncertain),
        turn("must not run", FinishReason::Stop).into(),
    ]));
    let host = TestHost::new(model.clone());
    let checkpoints = host.checkpoints();
    checkpoints.fault_next(BoundaryKind::Terminal, CutFault::Reject);
    let bindings = host
        .checkpoint_bindings()
        .0
        .with_model_recovery(Some(ModelRecoveryPolicy::default()));
    let agent = text_agent();
    let (_, result) = drain(agent.stream((), input(), bindings, RunOverrides::default())).await;
    assert!(matches!(
        result.outcome.disposition(),
        RunDisposition::Failed(_)
    ));
    assert_eq!(model.received().len(), 1);
    assert!(result.unresolved_primary.is_some());

    let original = checkpoints.head(&result.history.scope).unwrap();
    assert_eq!(original.kind(), BoundaryKind::Interrupted);
    let cut = Arc::new(
        serde_json::from_slice::<owlagent_harness::checkpoint::CheckpointCandidate>(
            &serde_json::to_vec(&*original).unwrap(),
        )
        .unwrap(),
    );
    let mut request = owlagent_harness::checkpoint::RestoreRequest::new(cut.clone());
    request.input = Some(offer("unverified-restore", HandoffMode::Queued).input);
    let bindings = host.successor_bindings(&cut).unwrap().0;
    let (_, restored) =
        drain(agent.stream_from((), request, bindings, RunOverrides::default())).await;
    assert_eq!(failed(&restored).code, failed(&result).code);
    assert_eq!(model.received().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn exact_verification_allows_a_new_projection_without_reoffering_user_input() {
    use owlagent_core::{CallKey, ResponseId};
    use owlagent_model::{DispatchEvidence, DispatchObservation, NativeEffectEvidence};

    let native = NativeEffectEvidence {
        key: CallKey {
            response_id: ResponseId::new("native-observed"),
            ordinal: 0,
        },
        provider_call_id: "native-call".into(),
        kind: "fixture".into(),
        result_observed: true,
    };
    for verified in [false, true] {
        let model = Arc::new(ScriptedModel::new([
            timeout_turn(DispatchFailure::UncertainObserved(Box::new(
                DispatchObservation {
                    native_effects: vec![native.clone()],
                    ..Default::default()
                },
            ))),
            turn("verified", FinishReason::Stop).into(),
        ]));
        let host = TestHost::new(model.clone());
        let bindings = host.bindings().0;
        let id = bindings.identity().run_id.clone();
        let checks = Arc::new(AtomicUsize::new(0));
        let count = checks.clone();
        let expected_native = native.clone();
        let mut policy = ModelRecoveryPolicy::default();
        if verified {
            policy.verify_effects = Some(Arc::new(move |identity, evidence| {
                assert_eq!(identity.run_id, id);
                assert_eq!(evidence.dispatch, DispatchEvidence::Possible);
                assert_eq!(
                    evidence.native_effects.as_slice(),
                    std::slice::from_ref(&expected_native)
                );
                count.fetch_add(1, Ordering::SeqCst);
                Box::pin(std::future::ready(Ok(())))
            }));
        }
        let (_, result) = drain(text_agent().stream(
            (),
            input(),
            bindings.with_model_recovery(Some(policy)),
            RunOverrides::default(),
        ))
        .await;
        assert_eq!(checks.load(Ordering::SeqCst), usize::from(verified));
        let turns = model.received();
        if verified {
            assert_eq!(result.output.as_deref(), Some("verified"));
            assert_eq!(turns.len(), 2);
            assert_ne!(turns[0].1.call_id, turns[1].1.call_id);
            assert!(!turns[1].0.requires_predecessor());
            assert!(turns[1].0.history().messages.iter().all(|message| match message {
                Message::Request(request) => request.parts.iter().all(|part| !matches!(part, RequestPart::UserInput { input: key, .. } if key == &input().key)),
                Message::Response(_) => true,
            }));
        } else {
            assert_eq!(turns.len(), 1);
            assert_eq!(
                result.unresolved_primary.unwrap().native_effects.as_slice(),
                std::slice::from_ref(&native)
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn preempt_does_not_consume_or_reset_the_primary_recovery_streak() {
    let (mut pause, waiter) = StepBarrier::pair();
    let second = text("partial")
        .into_iter()
        .chain([Step::Pause(waiter)])
        .collect::<Vec<_>>();
    let model = Arc::new(ScriptedModel::new([
        timeout_turn(DispatchFailure::NeverStarted),
        second.into(),
        timeout_turn(DispatchFailure::NeverStarted),
        turn("must not run", FinishReason::Stop).into(),
    ]));
    let host =
        TestHost::new(model.clone()).with_execution(Arc::new(TestExecution::default()), true);
    let bindings = host
        .bindings()
        .0
        .with_model_recovery(Some(ModelRecoveryPolicy {
            max_attempts: 2,
            ..Default::default()
        }));
    let stream = text_agent().stream((), input(), bindings, RunOverrides::default());
    let handle = stream.steering();
    let ((events, result), receipt) = tokio::join!(drain(stream), async {
        pause.arrived().await.unwrap();
        handle
            .submit(
                offer("during-retry", HandoffMode::StrictPreempt),
                SteeringOptions::default(),
                |_| Ok(()),
            )
            .await
            .unwrap()
    });
    assert_eq!(receipt.action, HandoffAction::CancelAttempt);
    assert_eq!(failed(&result).code, "primary_timeout");
    assert_eq!(model.received().len(), 3);
    assert_eq!(
        events
            .iter()
            .filter_map(|event| match event {
                HarnessObservation::Recovery {
                    retry,
                    reason: NewGenerationReason::Recovery,
                    ..
                } => Some(*retry),
                _ => None,
            })
            .collect::<Vec<_>>(),
        [1]
    );
}

#[tokio::test(start_paused = true)]
async fn run_cancellation_and_deadline_both_interrupt_backoff_before_the_factory() {
    use owlagent_harness::run::ModelContinuation;
    use tokio::time::Instant;

    for explicitly_cancelled in [false, true] {
        let model = Arc::new(ScriptedModel::new([
            timeout_turn(DispatchFailure::NeverStarted),
            turn("must not run", FinishReason::Stop).into(),
        ]));
        let host = TestHost::new(model.clone());
        let (bindings, cancellation) = host.bindings();
        let policy = ModelRecoveryPolicy {
            initial_delay: Duration::from_secs(60),
            max_delay: Duration::from_secs(60),
            continuation: Some(ModelContinuation::Factory(Arc::new(|_| {
                panic!("interrupted recovery never invokes its factory")
            }))),
            ..Default::default()
        };
        let overrides = RunOverrides {
            limits: RunLimits {
                deadline: (!explicitly_cancelled)
                    .then(|| (Instant::now() + Duration::from_secs(3)).into_std()),
                ..Default::default()
            },
            ..Default::default()
        };
        let mut stream = text_agent().stream(
            (),
            input(),
            bindings.with_model_recovery(Some(policy)),
            overrides,
        );
        let result = loop {
            match stream.next().await.unwrap() {
                HarnessRunEvent::Observation {
                    observation: HarnessObservation::Recovery { retry: 1, .. },
                    ..
                } => {
                    if explicitly_cancelled {
                        cancellation.cancel();
                    }
                }
                HarnessRunEvent::Result(event) => break event.result,
                HarnessRunEvent::Observation { .. } => (),
            }
        };
        if explicitly_cancelled {
            assert_eq!(result.outcome.disposition(), &RunDisposition::Cancelled);
        } else {
            assert!(
                matches!(result.outcome.disposition(), RunDisposition::Failed(error) if error.code == "run_deadline_elapsed")
            );
        }
        assert_eq!(model.received().len(), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn output_correction_and_primary_recovery_keep_separate_budgets() {
    let output = OutputContract::new(
        OutputSchema::Text,
        |candidate| match candidate {
            OutputCandidate::Text(text) => Ok(text),
            _ => unreachable!("text output"),
        },
        |text| {
            if text == "invalid" {
                Err(error("invalid_output", ErrorKind::OutputOrLimit))
            } else {
                Ok(())
            }
        },
        |_| None,
    );
    let agent = HarnessBuilder::new("separate-budgets")
        .output(output)
        .max_output_retries(1)
        .cost_policy(ModelCostPolicy::Disabled)
        .build()
        .unwrap();
    let model = Arc::new(ScriptedModel::new([
        timeout_turn(DispatchFailure::NeverStarted),
        turn("invalid", FinishReason::Stop).into(),
        timeout_turn(DispatchFailure::NeverStarted),
        turn("accepted", FinishReason::Stop).into(),
    ]));
    let host = TestHost::new(model);
    let bindings = host
        .bindings()
        .0
        .with_model_recovery(Some(ModelRecoveryPolicy {
            max_attempts: 2,
            ..Default::default()
        }));
    let (events, result) =
        drain(agent.stream((), input(), bindings, RunOverrides::default())).await;
    assert_eq!(result.output.as_deref(), Some("accepted"));
    assert_eq!(
        events
            .iter()
            .filter_map(|event| match event {
                HarnessObservation::Recovery { retry, reason, .. } => Some((*retry, *reason)),
                _ => None,
            })
            .collect::<Vec<_>>(),
        [
            (1, NewGenerationReason::Recovery),
            (1, NewGenerationReason::OutputRetry),
            (1, NewGenerationReason::Recovery)
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_preempted_unfenced_admission_never_starts_a_replacement() {
    use owlagent_model::{AdmittedGeneration, GenerationAdmission, GenerationAdmissionRequest};
    use tokio::sync::Notify;

    #[derive(Default)]
    struct AdmissionLatch {
        entered: Notify,
        calls: AtomicUsize,
    }

    impl GenerationAdmission for AdmissionLatch {
        fn admit(
            &self,
            _: GenerationAdmissionRequest,
        ) -> ModelFuture<'_, Result<AdmittedGeneration, SafeFailure>> {
            Box::pin(async {
                self.calls.fetch_add(1, Ordering::SeqCst);
                self.entered.notify_one();
                std::future::pending().await
            })
        }
    }

    let model = Arc::new(ScriptedModel::from_steps([turn(
        "must not run",
        FinishReason::Stop,
    )]));
    let host = TestHost::new(model).with_execution(Arc::new(TestExecution::default()), true);
    let admission = Arc::new(AdmissionLatch::default());
    let bindings = host
        .bindings()
        .0
        .with_model_call_check(admission.clone())
        .with_model_recovery(Some(ModelRecoveryPolicy::default()));
    let stream = text_agent().stream((), input(), bindings, RunOverrides::default());
    let handle = stream.steering();
    let ((_, result), receipt) = tokio::join!(drain(stream), async {
        admission.entered.notified().await;
        handle
            .submit(
                offer("unfenced", HandoffMode::StrictPreempt),
                SteeringOptions::default(),
                |_| Ok(()),
            )
            .await
            .unwrap()
    });
    assert_eq!(receipt.action, HandoffAction::CancelAttempt);
    assert_eq!(admission.calls.load(Ordering::SeqCst), 1);
    assert_eq!(result.pending.unfenced.len(), 1);
    assert_eq!(result.usage.requests, 0);
    assert_eq!(result.steering.pending_inputs()[0].key, receipt.input);
    assert!(matches!(
        result.outcome.disposition(),
        RunDisposition::Failed(_)
    ));
}

#[tokio::test(start_paused = true)]
async fn required_cleanup_failure_takes_precedence_over_primary_recovery() {
    struct FailingCleanup(CapabilityId);

    impl Capability for FailingCleanup {
        fn id(&self) -> &CapabilityId {
            &self.0
        }

        fn on_attempt_exit<'a>(
            &'a self,
            _: AgentContext<'a>,
            _: &'a AttemptFacts,
        ) -> ModelFuture<'a, Result<(), SafeFailure>> {
            Box::pin(std::future::ready(Err(error(
                "required_cleanup",
                ErrorKind::CapabilityOrLifecycle,
            ))))
        }
    }

    let agent = HarnessBuilder::new("cleanup-before-recovery")
        .output(OutputContract::text())
        .capability(Arc::new(FailingCleanup(CapabilityId::new(
            "required-cleanup",
        ))))
        .cost_policy(ModelCostPolicy::Disabled)
        .build()
        .unwrap();
    let model = Arc::new(ScriptedModel::new([
        timeout_turn(DispatchFailure::NeverStarted),
        turn("must not run", FinishReason::Stop).into(),
    ]));
    let host = TestHost::new(model.clone());
    let bindings = host
        .bindings()
        .0
        .with_model_recovery(Some(ModelRecoveryPolicy::default()));
    let (_, result) = drain(agent.stream((), input(), bindings, RunOverrides::default())).await;
    assert_eq!(failed(&result).code, "required_cleanup");
    assert_eq!(model.received().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn recovery_factory_error_and_cancellation_never_dispatch_a_replacement() {
    use owlagent_harness::run::ModelContinuation;

    for cancel in [true, false] {
        let model = Arc::new(ScriptedModel::new([
            timeout_turn(DispatchFailure::NeverStarted),
            turn("must not run", FinishReason::Stop).into(),
        ]));
        let host = TestHost::new(model.clone());
        let (bindings, token) = host.bindings();
        let (entered, entry) = oneshot::channel();
        let entered = Mutex::new(Some(entered));
        let policy = ModelRecoveryPolicy {
            continuation: Some(ModelContinuation::Factory(Arc::new(move |context| {
                assert_eq!(context.retry, 1);
                entered.lock().unwrap().take().unwrap().send(()).unwrap();
                Box::pin(async move {
                    if cancel {
                        std::future::pending().await
                    } else {
                        Err(error("factory_failed", ErrorKind::InputOrBinding))
                    }
                })
            }))),
            ..Default::default()
        };
        let task = tokio::spawn(drain(text_agent().stream(
            (),
            input(),
            bindings.with_model_recovery(Some(policy)),
            RunOverrides::default(),
        )));
        entry.await.unwrap();
        if cancel {
            token.cancel();
        }
        let (_, result) = task.await.unwrap();
        if cancel {
            assert_eq!(result.outcome.disposition(), &RunDisposition::Cancelled);
        } else {
            assert_eq!(failed(&result).code, "factory_failed");
        }
        assert_eq!(model.received().len(), 1);
    }
}

#[tokio::test]
async fn required_unknown_terminal_keeps_pending_input_and_original_submission() {
    let (mut barrier, waiter) = StepBarrier::pair();
    let model = Arc::new(ScriptedModel::from_steps([vec![Step::Pause(waiter)]]));
    let host = TestHost::new(model);
    let checkpoints = host.checkpoints();
    checkpoints.fault_next(BoundaryKind::Terminal, CutFault::Unknown);
    let (bindings, token) = host.checkpoint_bindings();
    let identity = bindings.identity().clone();
    let bindings = bindings.with_host_configuration(HostConfiguration {
        required_boundaries: [BoundaryKind::Terminal].into_iter().collect(),
        ..Default::default()
    });
    let stream = text_agent().stream((), input(), bindings, RunOverrides::default());
    let handle = stream.steering();
    let task = tokio::spawn(drain(stream));
    barrier.arrived().await.unwrap();
    let offer = offer("unknown-terminal", HandoffMode::Queued);
    let receipt = handle
        .submit(offer.clone(), SteeringOptions::default(), |record| {
            checkpoints.accept_steering(&identity, record)
        })
        .await
        .unwrap();
    token.cancel();
    let (_, result) = task.await.unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Cancelled);
    assert_eq!(result.steering.pending_inputs()[0].key, offer.input.key);
    assert_eq!(
        handle.delivery(&receipt.input.source, &receipt.submission_id),
        DeliveryEvidence::Pending(receipt)
    );
    assert_eq!(
        checkpoints.head(&identity.history).unwrap().kind(),
        BoundaryKind::Interrupted
    );
}
