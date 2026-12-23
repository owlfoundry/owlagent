mod common;

use std::{pin::pin, sync::Arc, task::Poll};

use futures_util::{StreamExt, poll};
use owlagent_core::{ModelAttemptId, RawUsageReport, RetryHint, RunId, Usage, UsageUpdateMode};
use owlagent_model::{
    AdmittedGeneration, BudgetDisposition, CancellationToken, ContinuationRebindProof,
    DispatchError, DispatchEvidence, DispatchFailure, FinishReason, GenerationAdmission,
    GenerationAdmissionRequest, GenerationPath, Model, ModelFuture, ModelStreamEvent,
    NewGenerationReason, PartDelta, PartKind, ProjectionOptions, ProviderEvent, StreamDisposition,
    SuspensionRequirements, UsageWriterFence, normalize_usage,
    testing::{ScriptedModel, Step, Turn},
};

use common::{Admission, BudgetLog, failure, history, options, request, request_with};

fn finished() -> Step {
    Step::Emit(ProviderEvent::Finished {
        reason: FinishReason::Stop,
        safe_detail: None,
    })
}

#[tokio::test]
async fn refusal_limits_and_cancellation_prevent_dispatch() {
    let model = Arc::new(ScriptedModel::from_steps([vec![finished()]]));
    let binding: Arc<dyn Model> = model.clone();
    let gate: Arc<dyn GenerationAdmission> = Arc::new(Admission {
        refusal: Some(failure("denied")),
        ..Admission::default()
    });
    let refused = binding
        .stream(
            request(binding.profile(), 0),
            gate.as_ref(),
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(refused.failure.code, "model_call_check_failed");
    assert!(refused.evidence.is_none());
    let admission = Admission::default();
    for (usage, code) in [
        (true, "usage_limit_exceeded"),
        (false, "usage_capacity_exceeded"),
    ] {
        let mut req = request(model.profile(), 0);
        req.limits.usage_exhausted = usage;
        req.limits.capacity_exhausted = !usage;
        let err = model
            .stream(req, &admission, CancellationToken::new())
            .await
            .unwrap_err();
        assert_eq!(err.failure.code, code);
        assert_eq!(
            err.failure.retry_hint,
            usage.then_some(RetryHint::DependencyChange)
        );
    }
    let cancel = CancellationToken::new();
    cancel.cancel();
    assert_eq!(
        model
            .stream(request(model.profile(), 0), &admission, cancel)
            .await
            .unwrap_err()
            .failure
            .code,
        "model_cancelled"
    );
    assert_eq!(admission.calls(), 0);
    assert!(model.received().is_empty());

    let cancel = CancellationToken::new();
    let admission = Admission {
        cancel_after_admit: Some(cancel.clone()),
        ..Admission::default()
    };
    let cancelled = model
        .stream(request(model.profile(), 0), &admission, cancel)
        .await
        .unwrap_err();
    assert_eq!(cancelled.failure.code, "model_cancelled");
    let evidence = cancelled.evidence.unwrap();
    assert_eq!(evidence.request_count(), 0);
    assert_eq!(
        admission.log(),
        [BudgetLog::Finished(
            evidence.call_id,
            Box::new(BudgetDisposition::ReleaseUnused)
        )]
    );
    assert!(model.received().is_empty());
}

struct PendingAdmission;
impl GenerationAdmission for PendingAdmission {
    fn admit(
        &self,
        _: GenerationAdmissionRequest,
    ) -> ModelFuture<'_, Result<AdmittedGeneration, owlagent_core::SafeFailure>> {
        Box::pin(std::future::pending())
    }
}

#[tokio::test]
async fn cancellation_wakes_pending_admission() {
    let model = ScriptedModel::from_steps([vec![finished()]]);
    let cancel = CancellationToken::new();
    let result = model.stream(
        request(model.profile(), 0),
        &PendingAdmission,
        cancel.clone(),
    );
    let mut result = pin!(result);
    assert!(poll!(result.as_mut()).is_pending());
    cancel.cancel();
    assert_eq!(result.await.unwrap_err().failure.code, "model_cancelled");
    assert!(model.received().is_empty());
}

#[tokio::test]
async fn auth_replay_keeps_admission_while_repair_and_fallback_allocate_fresh_calls() {
    let model = ScriptedModel::new([
        Turn::Reject(DispatchError {
            failure: failure("credentials_rejected"),
            disposition: DispatchFailure::ReplayableNeverStarted,
        }),
        Turn::from(vec![finished()]),
        Turn::from(vec![finished()]),
        Turn::from(vec![finished()]),
    ]);
    let admission = Admission::default();
    let authorize = CancellationToken::new();
    let auth = model
        .stream(request(model.profile(), 0), &admission, authorize.clone())
        .await
        .unwrap_err();
    let id = auth.evidence.unwrap().call_id;
    assert_eq!(admission.log(), [] as [BudgetLog; 0]);
    let mut retry = request(model.profile(), 0);
    retry.path = GenerationPath::ReuseVerifiedPreDispatch(auth.reuse.unwrap());
    retry.authorize_reuse = Some(Box::new(|_| true));
    let retried = model
        .stream(retry, &admission, authorize.clone())
        .await
        .unwrap()
        .collect()
        .await;
    assert_eq!(retried.metadata.call_id, id);
    assert_eq!(admission.calls(), 1);
    for reason in [
        NewGenerationReason::ExactRepair,
        NewGenerationReason::Fallback,
    ] {
        let mut req = request(model.profile(), 0);
        req.path = GenerationPath::NewGeneration(reason);
        let result = model
            .stream(req, &admission, authorize.clone())
            .await
            .unwrap()
            .collect()
            .await;
        assert_ne!(result.metadata.call_id, id);
    }
    let seen = model.received();
    assert_eq!(seen[0].1.call_id, seen[1].1.call_id);
    assert_ne!(seen[2].1.call_id, seen[3].1.call_id);
    assert_eq!(
        *admission.reasons.lock().unwrap(),
        [
            NewGenerationReason::Primary,
            NewGenerationReason::ExactRepair,
            NewGenerationReason::Fallback
        ]
    );
}

#[tokio::test]
async fn lost_ack_and_early_drop_preserve_original_obligation_and_unknown_counts() {
    let admission = Admission {
        fail_finalization: true,
        ..Admission::default()
    };
    let model = ScriptedModel::new([
        Turn::Reject(DispatchError {
            failure: failure("timeout"),
            disposition: DispatchFailure::Uncertain,
        }),
        Turn::from(vec![finished()]),
    ]);
    let failed = model
        .stream(
            request(model.profile(), 0),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert!(failed.reuse.is_none());
    assert_eq!(failed.cleanup_failure.unwrap().code, "budget_ack_lost");
    let evidence = failed.evidence.unwrap();
    assert_eq!(evidence.dispatch, DispatchEvidence::Possible);
    assert_eq!(evidence.request_count(), 1);
    assert_eq!(evidence.usage.usage.counts.output_tokens, None);
    let log = admission.log();
    let [
        BudgetLog::Finished(_, attempted),
        BudgetLog::Abandoned(pending),
    ] = log.as_slice()
    else {
        panic!("expected attempted reconciliation and handoff");
    };
    assert_eq!(
        **attempted,
        BudgetDisposition::Reconcile((*evidence).clone())
    );
    assert_eq!(pending.evidence, *evidence);
    let stream = model
        .stream(
            request(model.profile(), 1),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let id = stream.metadata().call_id.clone();
    drop(stream);
    let log = admission.log();
    let BudgetLog::Abandoned(pending) = log.last().unwrap() else {
        panic!("expected synchronous handoff");
    };
    assert_eq!(pending.evidence.call_id, id);
    assert!(matches!(
        pending.disposition,
        BudgetDisposition::Reconcile(_)
    ));
}

#[tokio::test]
async fn drop_while_dispatch_is_pending_retains_possible_dispatch() {
    let profile = owlagent_model::testing::fixture_profile();
    let admission = Admission::default();
    let mut open = Box::pin(owlagent_model::establish(
        &profile,
        request(&profile, 0),
        &admission,
        CancellationToken::new(),
        owlagent_model::Transport::InMemory,
        |_| std::future::pending(),
    ));
    assert_eq!(poll!(open.as_mut()).map(|_| ()), Poll::Pending);
    drop(open);
    let log = admission.log();
    let [BudgetLog::Abandoned(pending)] = log.as_slice() else {
        panic!("expected an original pending hold");
    };
    assert_eq!(pending.evidence.call_id.as_str(), "call-0");
    assert_eq!(pending.evidence.dispatch, DispatchEvidence::Possible);
}

fn usage(position: u64, mode: UsageUpdateMode, output_tokens: Option<u64>) -> ProviderEvent {
    ProviderEvent::Usage(normalize_usage(
        position,
        mode,
        &RawUsageReport {
            counts: Usage {
                output_tokens,
                ..Usage::default()
            },
            ..RawUsageReport::default()
        },
    ))
}

#[tokio::test]
async fn usage_preserves_measured_zero_and_rejects_position_conflicts() {
    let admission = Admission::default();
    let cumulative = UsageUpdateMode::Cumulative;
    let incremental = UsageUpdateMode::Incremental;
    let report = usage(2, incremental, Some(2));
    let model = ScriptedModel::from_steps([
        vec![
            Step::Emit(usage(1, cumulative, Some(0))),
            Step::Emit(report.clone()),
            Step::Emit(report),
            finished(),
        ],
        vec![
            Step::Emit(usage(1, cumulative, None)),
            Step::Emit(usage(1, cumulative, Some(0))),
            finished(),
        ],
    ]);
    let result = model
        .stream(
            request(model.profile(), 0),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .collect()
        .await;
    assert_eq!(result.evidence.usage.usage.counts.output_tokens, Some(2));
    assert_eq!(result.evidence.usage.usage.counts.input_tokens, None);
    let result = model
        .stream(
            request(model.profile(), 1),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .collect()
        .await;
    assert!(
        matches!(result.disposition, StreamDisposition::Interrupted { failure, .. } if failure.code == "conflicting_usage_update")
    );
    assert_eq!(result.evidence.usage.usage.counts.output_tokens, None);
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "retains a single suspension and resume sequence"
)]
async fn suspension_rebinds_open_assembler_and_usage_to_same_generation() {
    let first = vec![
        Step::Emit(ProviderEvent::PartStart {
            id: 0,
            kind: PartKind::Text,
        }),
        Step::Emit(ProviderEvent::PartDelta {
            id: 0,
            delta: PartDelta::Text("partial".into()),
        }),
        Step::Emit(usage(1, UsageUpdateMode::Cumulative, Some(80))),
        Step::Emit(ProviderEvent::Suspended(SuspensionRequirements {
            predecessor: "p1".into(),
            continuation: "cursor".into(),
        })),
    ];
    let second = vec![
        Step::Emit(ProviderEvent::PartDelta {
            id: 0,
            delta: PartDelta::Text(" tail".into()),
        }),
        Step::Emit(ProviderEvent::PartEnd { id: 0, value: None }),
        Step::Emit(usage(2, UsageUpdateMode::Cumulative, Some(110))),
        finished(),
    ];
    let model = ScriptedModel::from_steps([first, second]);
    let admission = Admission::default();
    let stream = model
        .stream(
            request(model.profile(), 0),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let outcome = stream.collect().await;
    let StreamDisposition::Suspended(suspended) = outcome.disposition else {
        panic!("expected a suspension");
    };
    assert_eq!(suspended.usage().usage.counts.output_tokens, Some(80));
    let suspended = serde_json::from_value::<Box<owlagent_model::ProviderSuspension>>(
        serde_json::to_value(&suspended).unwrap(),
    )
    .unwrap();
    let mut req = request_with(
        model.profile(),
        0,
        &history(),
        ProjectionOptions {
            settings: owlagent_model::RequestSettings {
                predecessor: Some("p1".into()),
                ..Default::default()
            },
            ..options()
        },
    );
    req.binding.attempt = ModelAttemptId::new("resumed");
    req.binding.run = RunId::new("run-2");
    let fence = UsageWriterFence::verified_by_host(
        RunId::new("run"),
        req.binding.run.clone(),
        req.binding.contribution.usage_id.clone(),
    );
    let rejected = ContinuationRebindProof::verify(
        suspended.clone(),
        admission.permit(req.binding.clone(), outcome.metadata.call_id.clone()),
        &fence,
        "wrong",
        true,
    )
    .unwrap_err();
    assert_eq!(rejected.code, "usage_resume_required");
    assert_eq!(model.received().len(), 1);
    req.path = GenerationPath::ProviderContinuation(
        ContinuationRebindProof::verify(
            suspended,
            admission.permit(req.binding.clone(), outcome.metadata.call_id.clone()),
            &fence,
            "p1",
            true,
        )
        .unwrap(),
    );
    let mut stream = model
        .stream(req, &admission, CancellationToken::new())
        .await
        .unwrap();
    assert!(matches!(
        stream.next().await,
        Some(ModelStreamEvent::PartDelta { .. })
    ));
    let resumed = stream.collect().await;
    assert_eq!(admission.calls(), 1);
    assert_eq!(resumed.metadata.call_id, outcome.metadata.call_id);
    assert_eq!(resumed.metadata.contribution, outcome.metadata.contribution);
    let StreamDisposition::Completed(candidate) = resumed.disposition else {
        panic!("expected resumed completion");
    };
    assert_eq!(candidate.usage.counts.output_tokens, Some(110));
    assert_eq!(
        candidate
            .usage
            .counts
            .since(&outcome.evidence.usage.usage.counts)
            .output_tokens,
        Some(30)
    );
    assert_eq!(
        candidate.parts,
        [owlagent_core::ResponsePart::Content(
            owlagent_core::Content::Text("partial tail".into())
        )]
    );
}

#[tokio::test]
async fn replay_rejects_changed_projection_without_another_check_or_dispatch() {
    let model = ScriptedModel::new([Turn::Reject(DispatchError {
        failure: failure("auth"),
        disposition: DispatchFailure::ReplayableNeverStarted,
    })]);
    let admission = Admission::default();
    let error = model
        .stream(
            request(model.profile(), 0),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    let mut changed = request_with(
        model.profile(),
        0,
        &history(),
        ProjectionOptions {
            requested_id: "different".into(),
            ..options()
        },
    );
    changed.path = GenerationPath::ReuseVerifiedPreDispatch(error.reuse.unwrap());
    changed.authorize_reuse = Some(Box::new(|_| true));
    let result = model
        .stream(changed, &admission, CancellationToken::new())
        .await
        .unwrap_err();
    assert_eq!(result.failure.code, "model_call_check_failed");
    assert_eq!(model.received().len(), 1);
    assert_eq!(admission.calls(), 1);
    assert!(
        matches!(admission.log().as_slice(), [BudgetLog::Finished(_, disposition)] if **disposition == BudgetDisposition::ReleaseUnused)
    );
}

#[tokio::test]
async fn pending_budget_does_not_hold_a_cancelled_stream_open() {
    let (mut barrier, waiter) = owlagent_model::testing::StepBarrier::pair();
    let model = ScriptedModel::from_steps([vec![Step::Pause(waiter), finished()]]);
    let admission = Admission {
        stall_finalization: true,
        ..Admission::default()
    };
    let cancel = CancellationToken::new();
    let mut stream = model
        .stream(request(model.profile(), 0), &admission, cancel.clone())
        .await
        .unwrap();
    {
        let mut next = pin!(stream.next());
        assert!(poll!(next.as_mut()).is_pending());
        barrier.arrived().await.unwrap();
        cancel.cancel();
        assert!(
            matches!(poll!(next.as_mut()), Poll::Ready(Some(ModelStreamEvent::Interrupted(failure))) if failure.code == "model_cancelled")
        );
    }
    let outcome = stream.outcome().unwrap();
    assert_eq!(
        outcome.cleanup_failure.as_ref().unwrap().code,
        "budget_disposition_pending"
    );
    assert!(
        matches!(admission.log().as_slice(), [BudgetLog::Finished(id, _), BudgetLog::Abandoned(handoff)] if id == &handoff.evidence.call_id)
    );
}
