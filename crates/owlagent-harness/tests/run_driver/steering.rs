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
            Step::Emit(ProviderEvent::Usage(usage(1, Some(7), Some(2)))),
            Step::Pause(waiter),
            finish(FinishReason::Stop),
        ])
        .collect();
    let second = text("replacement")
        .into_iter()
        .chain([
            Step::Emit(ProviderEvent::Usage(usage(1, Some(3), Some(1)))),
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
        if expected >= 3 {
            assert!(
                events
                    .iter()
                    .any(|event| matches!(event, HarnessObservation::Recovery {
                retry: 2, delay, ..
            } if delay.is_zero()))
            );
        }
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
#[expect(
    clippy::too_many_lines,
    reason = "pairs live verification with both cold successors using the same evidence"
)]
async fn exact_verification_allows_a_new_projection_without_reoffering_user_input() {
    use owlagent_core::{CallKey, ResponseId};
    use owlagent_harness::checkpoint::{CheckpointCandidate, RestoreRequest};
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
            turn("successor", FinishReason::Stop).into(),
        ]));
        let host = TestHost::new(model.clone());
        let bindings = host
            .checkpoint_bindings()
            .0
            .with_host_configuration(HostConfiguration {
                required_boundaries: [BoundaryKind::ReadyForModel, BoundaryKind::Terminal]
                    .into_iter()
                    .collect(),
                ..Default::default()
            });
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
            assert_eq!(result.pending.native_effects, []);
            let ready = host
                .checkpoints()
                .retained()
                .into_iter()
                .find(|cut| {
                    matches!(
                        cut.state().frontier,
                        Frontier::ReadyForModel {
                            reason: owlagent_harness::checkpoint::NextModel::Recovery
                        }
                    )
                })
                .unwrap();
            let ready_wire = serde_json::to_value(&*ready).unwrap();
            assert_eq!(
                ready_wire["state"]["owlagent.usage"]["native_effects"],
                json!([])
            );
            let _: CheckpointCandidate = serde_json::from_value(ready_wire).unwrap();
            assert_eq!(turns.len(), 2);
            assert_ne!(turns[0].1.call_id, turns[1].1.call_id);
            assert!(!turns[1].0.requires_predecessor());
            assert!(turns[1].0.history().messages.iter().all(|message| match message {
                Message::Request(request) => request.parts.iter().all(|part| !matches!(part, RequestPart::UserInput { input: key, .. } if key == &input().key)),
                Message::Response(_) => true,
            }));
        } else {
            assert_eq!(turns.len(), 1);
            assert_eq!(result.pending.native_effects, std::slice::from_ref(&native));
            assert_eq!(
                result
                    .unresolved_primary
                    .as_ref()
                    .unwrap()
                    .native_effects
                    .as_slice(),
                std::slice::from_ref(&native)
            );
        }
        let terminal = host.checkpoints().head(&result.history.scope).unwrap();
        assert_eq!(terminal.kind(), BoundaryKind::Terminal);
        let wire = serde_json::to_value(&*terminal).unwrap();
        assert_eq!(
            wire["state"]["owlagent.usage"]["native_effects"]
                .as_array()
                .unwrap()
                .len(),
            usize::from(!verified)
        );
        let cold = Arc::new(serde_json::from_value::<CheckpointCandidate>(wire).unwrap());
        let mut request = RestoreRequest::new(cold.clone());
        request.input = Some(offer("after-native-cut", HandoffMode::Queued).input);
        if !verified {
            let unverified = text_agent()
                .run_from(
                    (),
                    request.clone(),
                    host.successor_bindings(&cold).unwrap().0,
                    RunOverrides::default(),
                )
                .await
                .unwrap();
            assert_eq!(failed(&unverified).code, "model_recovery_unresolved");
            assert_eq!(model.received().len(), 1);
        }
        request.resume_usage = true;
        let mut bindings = host.successor_bindings(&cold).unwrap().0;
        if let Some(evidence) = result.unresolved_primary {
            bindings = bindings.with_model_recovery(ModelRecoveryPolicy {
                verify_effects: Some(Arc::new(move |_, observed| {
                    assert_eq!(observed, &*evidence);
                    Box::pin(std::future::ready(Ok(())))
                })),
                ..Default::default()
            });
        }
        let resumed = text_agent()
            .run_from((), request, bindings, RunOverrides::default())
            .await
            .unwrap();
        assert_eq!(
            resumed.output.as_deref(),
            Some(if verified { "successor" } else { "verified" })
        );
        assert_eq!(resumed.pending.native_effects, []);
        assert_eq!(model.received().len(), turns.len() + 1);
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
#[expect(
    clippy::too_many_lines,
    reason = "both durable cuts share the exact dispatch assertions"
)]
async fn cancelled_open_generation_requires_cold_verification_before_new_input_dispatch() {
    use owlagent_harness::checkpoint::{CheckpointCandidate, RestoreRequest};
    use owlagent_model::DispatchEvidence;

    for (unknown_terminal, kind) in [
        (true, BoundaryKind::Interrupted),
        (false, BoundaryKind::Terminal),
    ] {
        let (mut barrier, waiter) = StepBarrier::pair();
        let model = Arc::new(ScriptedModel::from_steps([
            vec![Step::Pause(waiter)],
            turn("restored", FinishReason::Stop),
        ]));
        let host = TestHost::new(model.clone());
        let checkpoints = host.checkpoints();
        if unknown_terminal {
            checkpoints.fault_next(BoundaryKind::Terminal, CutFault::Unknown);
        }
        let (bindings, token) = host.checkpoint_bindings();
        let identity = bindings.identity().clone();
        let bindings = bindings.with_host_configuration(HostConfiguration {
            required_boundaries: [BoundaryKind::Terminal].into_iter().collect(),
            ..Default::default()
        });
        let agent = text_agent();
        let stream = agent.stream((), input(), bindings, RunOverrides::default());
        let handle = stream.steering();
        let task = tokio::spawn(drain(stream));
        barrier.arrived().await.unwrap();
        let offer = offer("after-cancel", HandoffMode::Queued);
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
            DeliveryEvidence::Pending(receipt.clone())
        );
        let head = checkpoints.head(&identity.history).unwrap();
        assert_eq!(head.kind(), kind);
        let evidence = *head.state().unresolved_primary.clone().unwrap();
        assert_eq!(evidence.dispatch, DispatchEvidence::Dispatched);
        assert_eq!(result.unresolved_primary.as_deref(), Some(&evidence));
        let cold = Arc::new(
            serde_json::from_slice::<CheckpointCandidate>(&serde_json::to_vec(&*head).unwrap())
                .unwrap(),
        );
        let restore = RestoreRequest::new(cold.clone());
        let refused = agent
            .run_from(
                (),
                restore.clone(),
                host.successor_bindings(&cold).unwrap().0,
                RunOverrides::default(),
            )
            .await
            .unwrap();
        assert_eq!(failed(&refused).code, "model_recovery_unresolved");
        assert_eq!(model.received().len(), 1);
        let policy = ModelRecoveryPolicy {
            verify_effects: Some(Arc::new(move |_, observed| {
                assert_eq!(observed, &evidence);
                Box::pin(std::future::ready(Ok(())))
            })),
            ..Default::default()
        };
        let stream = agent.stream_from(
            (),
            restore,
            host.successor_bindings(&cold)
                .unwrap()
                .0
                .with_model_recovery(policy),
            RunOverrides::default(),
        );
        let restored_handle = stream.steering();
        let (_, restored) = drain(stream).await;
        assert_eq!(restored.output.as_deref(), Some("restored"));
        assert_eq!(
            restored_handle.delivery(&receipt.input.source, &receipt.submission_id),
            DeliveryEvidence::Incorporated(receipt)
        );
        let requests = model.received();
        assert_eq!(requests.len(), 2);
        let inputs: Vec<_> = requests[1]
            .0
            .history()
            .messages
            .iter()
            .filter_map(|message| match message {
                Message::Request(request) => Some(request.parts.iter()),
                Message::Response(_) => None,
            })
            .flatten()
            .filter_map(|part| match part {
                RequestPart::UserInput { input, .. } => Some(input),
                _ => None,
            })
            .collect();
        assert_eq!(inputs, [&offer.input.key]);
    }
}

#[tokio::test]
async fn strict_preempt_settles_full_queue_before_the_consumer_resumes() {
    let (model, blocked, pulls) = backpressured_model(true);
    let host =
        TestHost::new(Arc::new(model)).with_execution(Arc::new(TestExecution::default()), true);
    let (bindings, cancellation) = host.bindings();
    let mut stream = text_agent().stream((), input(), bindings, RunOverrides::default());
    assert!(matches!(
        stream.next().await,
        Some(HarnessRunEvent::Observation {
            observation: HarnessObservation::RunStarted,
            ..
        })
    ));
    tokio::time::timeout(Duration::from_secs(1), blocked.notified())
        .await
        .unwrap();
    assert_eq!(pulls.load(Ordering::SeqCst), super::BLOCKED_DELTAS);
    let handle = stream.steering();
    let receipt = handle
        .submit(
            offer("while-blocked", HandoffMode::StrictPreempt),
            SteeringOptions::default(),
            |_| Ok(()),
        )
        .await
        .unwrap();
    assert_eq!(receipt.action, HandoffAction::CancelAttempt);
    tokio::time::timeout(Duration::from_secs(1), host.wait_for_reports(1))
        .await
        .unwrap();
    assert!(!cancellation.is_cancelled());
    let mut sequence = 1;
    loop {
        sequence += 1;
        match tokio::time::timeout(Duration::from_secs(1), stream.next())
            .await
            .unwrap()
            .unwrap()
        {
            HarnessRunEvent::Observation { header, .. } => assert_eq!(header.sequence, sequence),
            HarnessRunEvent::Result(event) => {
                assert_eq!(event.header.sequence, sequence);
                assert_eq!(event.result.output.as_deref(), Some("replacement"));
                break;
            }
        }
    }
    assert_eq!(host.evidence().admissions.len(), 2);
    assert_eq!(
        handle.delivery(&receipt.input.source, &receipt.submission_id),
        DeliveryEvidence::Incorporated(receipt.clone())
    );
}

#[tokio::test(start_paused = true)]
async fn recovery_waits_for_the_delay_reported_in_its_observation() {
    let model = Arc::new(ScriptedModel::new([
        timeout_turn(DispatchFailure::NeverStarted),
        turn("replacement", FinishReason::Stop).into(),
    ]));
    let host = TestHost::new(model.clone());
    let bindings = host.bindings().0.with_model_recovery(ModelRecoveryPolicy {
        initial_delay: Duration::from_secs(60),
        max_delay: Duration::from_secs(60),
        ..Default::default()
    });
    let mut stream = text_agent().stream((), input(), bindings, RunOverrides::default());
    let delay = loop {
        if let HarnessRunEvent::Observation {
            observation:
                HarnessObservation::Recovery {
                    retry: 1, delay, ..
                },
            ..
        } = stream.next().await.unwrap()
        {
            break delay;
        }
    };
    assert!((Duration::from_secs(30)..=Duration::from_secs(60)).contains(&delay));
    let tick = Duration::from_millis(5);
    tokio::time::advance(delay.checked_sub(tick).unwrap()).await;
    tokio::task::yield_now().await;
    assert_eq!(host.evidence().admissions.len(), 1);
    assert_eq!(model.received().len(), 1);
    tokio::time::advance(tick * 2).await;
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    assert_eq!(host.evidence().admissions.len(), 2);
    let result = stream.collect().await.unwrap();
    assert_eq!(result.output.as_deref(), Some("replacement"));
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum AnthropicReplacement {
    Preempt,
    OutputLimit,
    Verified,
}

fn anthropic_text(value: &str) -> String {
    [
        json!({"type":"message_start","message":{"id":"message","role":"assistant","content":[]}}),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":value}}),
    ]
    .iter()
    .map(anthropic_frame)
    .collect()
}

fn anthropic_frame(frame: &Value) -> String {
    format!(
        "event: {}\ndata: {frame}\n\n",
        frame["type"].as_str().unwrap()
    )
}

async fn anthropic_replacement_reply(
    socket: &mut tokio::net::TcpStream,
    text: &str,
    stop: &str,
    release: Option<oneshot::Receiver<()>>,
) {
    use tokio::io::AsyncWriteExt;

    let frames = anthropic_text(text);
    let terminal: String = [
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_delta","delta":{"stop_reason":stop}}),
        json!({"type":"message_stop"}),
    ]
    .iter()
    .map(anthropic_frame)
    .collect();
    let headers = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
        frames.len() + terminal.len()
    );
    socket.write_all(headers.as_bytes()).await.unwrap();
    socket.write_all(frames.as_bytes()).await.unwrap();
    if let Some(release) = release {
        release.await.unwrap();
        // The client owns the choice to stop reading a preempted body.
        let _ = socket.write_all(terminal.as_bytes()).await;
    } else {
        socket.write_all(terminal.as_bytes()).await.unwrap();
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one loopback fixture drives the three distinct replacement paths"
)]
async fn anthropic_wire_retains_the_prompt_for_ordinary_continuation_only() {
    use owlagent_model::{
        DispatchEvidence, Support,
        adapters::{
            EndpointPolicy, StaticApiKey, TransportLimits,
            anthropic::{AnthropicMessages, MessagesOptions},
        },
    };
    use tokio::{
        io::{AsyncWriteExt, BufReader},
        net::TcpListener,
        time::timeout,
    };

    for mode in [
        AnthropicReplacement::Preempt,
        AnthropicReplacement::OutputLimit,
        AnthropicReplacement::Verified,
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let (release, wait) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = BufReader::new(socket);
            let initial = http::request_body(&mut socket, None).await;
            match mode {
                AnthropicReplacement::Verified => {
                    let error = r#"{"error":{"type":"overloaded_error"}}"#;
                    let reply = format!(
                        "HTTP/1.1 503 Service Unavailable\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{error}",
                        error.len()
                    );
                    socket.get_mut().write_all(reply.as_bytes()).await.unwrap();
                }
                AnthropicReplacement::Preempt | AnthropicReplacement::OutputLimit => {
                    anthropic_replacement_reply(
                        socket.get_mut(),
                        "incomplete provider prefix",
                        "max_tokens",
                        (mode == AnthropicReplacement::Preempt).then_some(wait),
                    )
                    .await;
                }
            }
            drop(socket);
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = BufReader::new(socket);
            let replacement = http::request_body(&mut socket, None).await;
            anthropic_replacement_reply(socket.get_mut(), "finished", "end_turn", None).await;
            (initial, replacement)
        });
        let mut profile = owlagent_model::testing::fixture_profile();
        profile.route.origin.account = Some("wire-account".into());
        profile.capabilities.http = Support::Yes;
        profile.capabilities.output_limit = Some(256);
        let model = AnthropicMessages::bind(
            profile,
            Some(&base),
            MessagesOptions::default(),
            &EndpointPolicy {
                allow_loopback_cleartext: true,
                private_network_access: owlagent_core::PrivateNetworkAccess::AllowLocal,
                ..Default::default()
            },
            TransportLimits::default(),
            Arc::new(
                StaticApiKey::header("x-api-key", "fixture-key")
                    .unwrap()
                    .with_account("wire-account"),
            ),
        )
        .unwrap();
        let host = TestHost::new(Arc::new(model))
            .with_local_network()
            .with_execution(Arc::new(TestExecution::default()), true);
        let checks = Arc::new(AtomicUsize::new(0));
        let checked = checks.clone();
        let policy = ModelRecoveryPolicy {
            initial_delay: Duration::ZERO,
            retry_output_limit: true,
            verify_effects: Some(Arc::new(move |_, evidence| {
                assert_eq!(mode, AnthropicReplacement::Verified);
                assert_eq!(evidence.dispatch, DispatchEvidence::Possible);
                checked.fetch_add(1, Ordering::SeqCst);
                Box::pin(std::future::ready(Ok(())))
            })),
            ..Default::default()
        };
        let mut initial = input();
        let prompt = "original question to retain";
        initial.content = vec![Content::Text(prompt.into())];
        let mut stream = text_agent().stream(
            (),
            initial,
            host.bindings().0.with_model_recovery(policy),
            RunOverrides::default(),
        );
        if mode == AnthropicReplacement::Preempt {
            let handle = stream.steering();
            timeout(Duration::from_secs(2), async {
                loop {
                    match stream.next().await.unwrap() {
                        HarnessRunEvent::Observation {
                            observation: HarnessObservation::ModelTextDelta { .. },
                            ..
                        } => break,
                        HarnessRunEvent::Result(event) => panic!(
                            "unexpected terminal: {:?}",
                            event.result.outcome.disposition()
                        ),
                        HarnessRunEvent::Observation { .. } => (),
                    }
                }
                let receipt = handle
                    .submit(
                        offer("wire-steering", HandoffMode::StrictPreempt),
                        SteeringOptions::default(),
                        |_| Ok(()),
                    )
                    .await
                    .unwrap();
                assert_eq!(receipt.action, HandoffAction::CancelAttempt);
            })
            .await
            .unwrap();
            release.send(()).unwrap();
        }
        let result = timeout(Duration::from_secs(3), stream.collect())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            result.output.as_deref(),
            Some("finished"),
            "{mode:?}: {:?}",
            result.outcome.disposition()
        );
        let (first, second) = timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
        let first_user = &first["messages"][0];
        let replacement_user = &second["messages"][0];
        assert_eq!(first_user["role"], "user");
        assert!(first_user["content"].to_string().contains(prompt));
        assert_eq!(replacement_user["role"], "user");
        let replacement_json = second["messages"].to_string();
        if mode == AnthropicReplacement::Verified {
            assert!(!replacement_json.contains(prompt));
            assert!(
                replacement_user["content"]
                    .to_string()
                    .contains("The previous user input was already delivered.")
            );
        } else {
            assert!(replacement_user["content"].to_string().contains(prompt));
            assert!(replacement_json.contains("incomplete provider prefix"));
        }
        if mode == AnthropicReplacement::Preempt {
            assert!(replacement_json.contains("wire-steering"));
        }
        assert_eq!(
            checks.load(Ordering::SeqCst),
            usize::from(mode == AnthropicReplacement::Verified)
        );
        assert_eq!(host.evidence().admissions.len(), 2);
    }
}

#[tokio::test]
async fn google_array_billing_failure_is_not_retried_under_recovery_policy() {
    use owlagent_model::{
        Support,
        adapters::{
            EndpointPolicy, StaticApiKey, TransportLimits,
            google::{GenerateContentOptions, GoogleDeployment, GoogleGenerateContent},
        },
    };
    use tokio::{
        io::{AsyncWriteExt, BufReader},
        net::TcpListener,
        time::timeout,
    };

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let body = r#"[{"error":{"code":429,"status":"RESOURCE_EXHAUSTED","details":[{"reason":"BILLING_DISABLED"}]}}]"#;
        let reply = format!(
            "HTTP/1.1 429 Too Many Requests\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        let (socket, _) = listener.accept().await.unwrap();
        let mut socket = BufReader::new(socket);
        assert!(http::request_body(&mut socket, None).await["contents"].is_array());
        socket.get_mut().write_all(reply.as_bytes()).await.unwrap();
        listener
    });
    let mut profile = owlagent_model::testing::fixture_profile();
    profile.route.origin.account = Some("wire-account".into());
    profile.capabilities.http = Support::Yes;
    let model = GoogleGenerateContent::bind(
        profile,
        GoogleDeployment::GenerativeLanguage,
        Some(&base),
        GenerateContentOptions::default(),
        &EndpointPolicy {
            allow_loopback_cleartext: true,
            private_network_access: owlagent_core::PrivateNetworkAccess::AllowLocal,
            ..Default::default()
        },
        TransportLimits::default(),
        Arc::new(
            StaticApiKey::header("x-goog-api-key", "fixture-key")
                .unwrap()
                .with_account("wire-account"),
        ),
    )
    .unwrap();
    let host = TestHost::new(Arc::new(model)).with_local_network();
    let policy = ModelRecoveryPolicy {
        initial_delay: Duration::ZERO,
        verify_effects: Some(Arc::new(|_, _| {
            panic!("permanent billing errors must not reach verification")
        })),
        ..Default::default()
    };
    let (events, result) = timeout(
        Duration::from_secs(2),
        drain(text_agent().stream(
            (),
            input(),
            host.bindings().0.with_model_recovery(policy),
            RunOverrides::default(),
        )),
    )
    .await
    .unwrap();
    assert_eq!(failed(&result).code, "provider_http_rejected");
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, HarnessObservation::Recovery { .. }))
    );
    assert_eq!(host.evidence().admissions.len(), 1);
    let listener = server.await.unwrap();
    assert!(
        timeout(Duration::from_millis(10), listener.accept())
            .await
            .is_err()
    );
}
