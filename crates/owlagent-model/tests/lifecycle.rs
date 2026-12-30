mod common;

use std::{pin::pin, sync::Arc, task::Poll};

use bytes::Bytes;
use futures_util::{StreamExt, poll, stream::poll_fn};
use owlagent_core::{
    Annotations, BlobIntegrity, BlobRef, BytesValue, CanonicalHistory, Content, InputId, InputKey,
    InputSource, MediaSource, Message, ModelAttemptId, ModelRequest, RawUsageReport, RequestPart,
    ResponsePart, RetryHint, RunId, Usage, UsageRecordId, UsageUpdateMode,
};
use owlagent_model::{
    AdmittedGeneration, BudgetDisposition, CancellationToken, ContinuationRebindProof,
    DispatchDisposition, DispatchError, DispatchEvidence, DispatchStream, FinishReason,
    GenerationAdmission, GenerationAdmissionRequest, GenerationPath, HeaderPolicy, Model,
    ModelFuture, ModelProfile, ModelStreamEvent, ModelStreamRequest, NewGenerationReason,
    OutputRequirement, PartDelta, PartKind, PartValue, ProjectionOptions, ProviderEvent,
    ProviderSuspension, ReplayBytes, RequestSettings, StreamDisposition, Support,
    SuspensionRequirements, TransientInstruction, Transport, UsageWriterFence, establish,
    normalize_usage,
    testing::{FunctionModel, ScriptedModel, Step, StepBarrier, Turn, fixture_profile},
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
            cause: None,
            failure: Box::new(failure("credentials_rejected")),
            disposition: DispatchDisposition::ReplayableNeverStarted,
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
            cause: None,
            failure: Box::new(failure("timeout")),
            disposition: DispatchDisposition::Uncertain,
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

fn suspended() -> Step {
    Step::Emit(ProviderEvent::Suspended(SuspensionRequirements {
        predecessor: "p1".into(),
        continuation: "private-provider-cursor".into(),
    }))
}

fn continuation_request(
    profile: &ModelProfile,
    history: &CanonicalHistory,
    mut options: ProjectionOptions,
) -> ModelStreamRequest {
    options.settings.predecessor = Some("p1".into());
    rebound_request(request_with(profile, 0, history, options))
}

fn rebound_request(mut req: ModelStreamRequest) -> ModelStreamRequest {
    req.binding.attempt = ModelAttemptId::new("resumed");
    req.binding.run = RunId::new("run-2");
    req
}

fn rebind(
    req: &ModelStreamRequest,
    suspension: Box<ProviderSuspension>,
    admission: &Admission,
) -> ContinuationRebindProof {
    let fence = UsageWriterFence::verified_by_host(
        suspension.run().clone(),
        req.binding.run.clone(),
        req.binding.contribution.usage_id.clone(),
    );
    let permit = admission.permit(req.binding.clone(), suspension.call_id().clone());
    ContinuationRebindProof::verify(suspension, permit, &fence, "p1", true).unwrap()
}

async fn first_suspension(model: &ScriptedModel, admission: &Admission) -> Box<ProviderSuspension> {
    let outcome = model
        .stream(
            request(model.profile(), 0),
            admission,
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .collect()
        .await;
    let StreamDisposition::Suspended(suspension) = outcome.disposition else {
        panic!("expected a suspension");
    };
    suspension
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
        Step::Emit(ProviderEvent::PartStart {
            id: 1,
            kind: PartKind::PrivateReasoning,
        }),
        Step::Emit(ProviderEvent::PartDelta {
            id: 1,
            delta: PartDelta::Private(ReplayBytes::new(Bytes::from_static(b"private-prefix"))),
        }),
        Step::Emit(usage(1, UsageUpdateMode::Cumulative, Some(80))),
        suspended(),
    ];
    let second = vec![
        Step::Emit(ProviderEvent::PartDelta {
            id: 0,
            delta: PartDelta::Text(" tail".into()),
        }),
        Step::Emit(ProviderEvent::PartEnd { id: 0, value: None }),
        Step::Emit(ProviderEvent::PartEnd { id: 1, value: None }),
        Step::Emit(usage(2, UsageUpdateMode::Cumulative, Some(110))),
        finished(),
    ];
    let model = ScriptedModel::from_steps([first, second]);
    let admission = Admission::default();
    let mut stream = model
        .stream(
            request_with(model.profile(), 0, &history(), options()),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let mut public = Vec::new();
    while let Some(event) = stream.next().await {
        public.push(serde_json::to_value(&event).unwrap());
    }
    assert_eq!(public.last(), Some(&serde_json::json!("Suspended")));
    assert_eq!(
        public[3]["PartDelta"]["delta"],
        serde_json::json!({"Private": null})
    );
    let outcome = stream.outcome().unwrap().clone();
    let StreamDisposition::Suspended(suspended) = outcome.disposition else {
        panic!("expected a suspension");
    };
    assert_eq!(suspended.usage().usage.counts.output_tokens, Some(80));
    let checkpoint = serde_json::to_string(&suspended).unwrap();
    assert!(checkpoint.contains("private-provider-cursor"));
    let suspended = serde_json::from_str::<Box<ProviderSuspension>>(&checkpoint).unwrap();
    let mut req = continuation_request(model.profile(), &history(), options());
    let mut explicit_wrong = rebound_request(request_with(
        model.profile(),
        0,
        &history(),
        ProjectionOptions {
            settings: RequestSettings {
                predecessor: Some("wrong".into()),
                ..RequestSettings::default()
            },
            ..options()
        },
    ));
    explicit_wrong.path = GenerationPath::ProviderContinuation(rebind(
        &explicit_wrong,
        suspended.clone(),
        &admission,
    ));
    let rejected = model
        .stream(explicit_wrong, &admission, CancellationToken::new())
        .await
        .unwrap_err();
    assert_eq!(rejected.failure.code, "usage_resume_required");
    assert_eq!(model.received().len(), 1);
    req.path = GenerationPath::ProviderContinuation(rebind(&req, suspended, &admission));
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
    let [
        ResponsePart::Content(Content::Text(text)),
        ResponsePart::PrivateReasoning(private),
    ] = candidate.parts.as_slice()
    else {
        panic!("expected resumed text and private reasoning");
    };
    assert_eq!(text, "partial tail");
    assert_eq!(
        private.payload,
        BytesValue::Inline(Bytes::from_static(b"private-prefix"))
    );
}

#[tokio::test]
async fn resumes_a_v1_suspension_saved_before_reasoning_mode_control() {
    // Saved by suspension_rebinds_open_assembler_and_usage_to_same_generation at 5796126.
    let checkpoint: Box<ProviderSuspension> =
        serde_json::from_str(include_str!("fixtures/provider-suspension-v1.json")).unwrap();
    let model = ScriptedModel::from_steps([vec![
        Step::Emit(ProviderEvent::PartEnd { id: 0, value: None }),
        Step::Emit(ProviderEvent::PartEnd { id: 1, value: None }),
        finished(),
    ]]);
    let admission = Admission::default();
    let mut changed_profile = model.profile().clone();
    changed_profile.capabilities.reasoning_mode_control = Support::Yes;
    let changed = ScriptedModel::from_steps([]).with_profile(changed_profile);
    let mut req = continuation_request(changed.profile(), &history(), options());
    req.path = GenerationPath::ProviderContinuation(rebind(&req, checkpoint.clone(), &admission));
    let rejected = changed
        .stream(req, &admission, CancellationToken::new())
        .await
        .unwrap_err();
    assert_eq!(rejected.failure.code, "usage_resume_required");
    assert!(changed.received().is_empty());

    let mut req = continuation_request(model.profile(), &history(), options());
    let call_id = checkpoint.call_id().clone();
    req.path = GenerationPath::ProviderContinuation(rebind(&req, checkpoint, &admission));
    let resumed = model
        .stream(req, &admission, CancellationToken::new())
        .await
        .unwrap()
        .collect()
        .await;
    let StreamDisposition::Completed(candidate) = resumed.disposition else {
        panic!("expected resumed completion");
    };
    assert_eq!(resumed.metadata.call_id, call_id);
    assert_eq!(admission.calls(), 0);
    assert_eq!(candidate.usage.counts.output_tokens, Some(80));
    assert_eq!(
        candidate.parts[0],
        ResponsePart::Content(Content::Text("partial".into()))
    );
}

#[tokio::test]
async fn continuation_preserves_original_conversation_and_passes_verified_predecessor() {
    let mut profile = fixture_profile();
    profile.capabilities.conversation = Support::Yes;
    let model = ScriptedModel::from_steps([vec![suspended()]]).with_profile(profile);
    let admission = Admission::default();
    let with_conversation = |conversation: &str, dynamic: &str| {
        request_with(
            model.profile(),
            0,
            &history(),
            ProjectionOptions {
                settings: RequestSettings {
                    conversation: Some(conversation.into()),
                    ..RequestSettings::default()
                },
                instructions: vec![TransientInstruction::dynamic(dynamic)],
                ..options()
            },
        )
    };
    let outcome = model
        .stream(
            with_conversation("c1", "before"),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .collect()
        .await;
    let StreamDisposition::Suspended(checkpoint) = outcome.disposition else {
        panic!("expected a conversation suspension");
    };
    let mut req = rebound_request(with_conversation("c1", "before"));
    let fence = UsageWriterFence::verified_by_host(
        checkpoint.run().clone(),
        req.binding.run.clone(),
        req.binding.contribution.usage_id.clone(),
    );
    let rejected = ContinuationRebindProof::verify(
        checkpoint.clone(),
        admission.permit(req.binding.clone(), checkpoint.call_id().clone()),
        &fence,
        "wrong",
        true,
    )
    .unwrap_err();
    assert_eq!(rejected.code, "usage_resume_required");

    for (conversation, dynamic) in [("c2", "before"), ("c1", "after")] {
        let mut changed = rebound_request(with_conversation(conversation, dynamic));
        changed.path =
            GenerationPath::ProviderContinuation(rebind(&changed, checkpoint.clone(), &admission));
        let rejected = model
            .stream(changed, &admission, CancellationToken::new())
            .await
            .unwrap_err();
        assert_eq!(rejected.failure.code, "usage_resume_required");
        assert_eq!(model.received().len(), 1);
    }

    let call_id = checkpoint.call_id().clone();
    req.path = GenerationPath::ProviderContinuation(rebind(&req, checkpoint, &admission));
    let resumed = establish(
        model.profile(),
        req,
        &admission,
        CancellationToken::new(),
        Transport::InMemory,
        |dispatch| async move {
            assert_eq!(
                dispatch.prepared.settings().conversation.as_deref(),
                Some("c1")
            );
            assert!(dispatch.prepared.settings().predecessor.is_none());
            let requirements = dispatch.continuation.as_ref().unwrap().requirements();
            assert_eq!(requirements.predecessor, "p1");
            assert_eq!(requirements.continuation, "private-provider-cursor");
            let source = futures_util::stream::iter([ProviderEvent::Finished {
                reason: FinishReason::Stop,
                safe_detail: None,
            }]);
            Ok(DispatchStream::new(source, Transport::InMemory))
        },
    )
    .await
    .unwrap()
    .collect()
    .await;
    assert!(matches!(
        resumed.disposition,
        StreamDisposition::Completed(_)
    ));
    assert_eq!(resumed.metadata.call_id, call_id);
    assert_eq!(admission.calls(), 1);
}

#[tokio::test]
async fn mismatched_continuation_permit_reconciles_without_transferring_usage() {
    let model = ScriptedModel::from_steps([vec![
        Step::Emit(usage(1, UsageUpdateMode::Cumulative, Some(80))),
        suspended(),
    ]]);
    let admission = Admission::default();
    let checkpoint = first_suspension(&model, &admission).await;
    let mut req = continuation_request(model.profile(), &history(), options());
    let fence = UsageWriterFence::verified_by_host(
        checkpoint.run().clone(),
        req.binding.run.clone(),
        req.binding.contribution.usage_id.clone(),
    );
    let call_id = checkpoint.call_id().clone();
    req.binding.contribution.record_id = UsageRecordId::new("foreign-record");
    let permit = admission.permit(req.binding.clone(), call_id.clone());
    let rejected =
        ContinuationRebindProof::verify(checkpoint, permit, &fence, "p1", true).unwrap_err();
    assert_eq!(rejected.code, "usage_resume_required");
    let log = admission.log();
    let [_, BudgetLog::Abandoned(handoff)] = log.as_slice() else {
        panic!("expected reconciliation handoff for the mismatched permit");
    };
    assert_eq!(handoff.evidence.call_id, call_id);
    assert_eq!(
        handoff.evidence.binding.contribution,
        req.binding.contribution
    );
    assert_eq!(handoff.evidence.dispatch, DispatchEvidence::Possible);
    assert_eq!(handoff.evidence.usage.usage.counts.output_tokens, None);
    assert_eq!(
        handoff.disposition,
        BudgetDisposition::Reconcile(handoff.evidence.clone())
    );
    assert_eq!(model.received().len(), 1);
    assert_eq!(admission.calls(), 1);
}

#[tokio::test]
async fn continuation_rejects_changed_history_output_and_headers_before_dispatch() {
    let model = ScriptedModel::from_steps([vec![suspended()]]);
    let admission = Admission::default();
    let checkpoint = first_suspension(&model, &admission).await;
    let checkpoint = serde_json::to_string(&checkpoint).unwrap();
    let mut changed_history = history();
    changed_history
        .messages
        .push(Message::Request(ModelRequest {
            parts: vec![RequestPart::UserInput {
                input: InputKey {
                    source: InputSource::new("user"),
                    input_id: InputId::new("queued"),
                },
                content: vec![Content::Text("queued for the next request".into())],
                annotations: Annotations::new(),
            }],
            annotations: Annotations::new(),
        }));
    let requests = [
        continuation_request(model.profile(), &changed_history, options()),
        continuation_request(
            model.profile(),
            &history(),
            ProjectionOptions {
                output: OutputRequirement::Native { schema: None },
                ..options()
            },
        ),
        continuation_request(
            model.profile(),
            &history(),
            ProjectionOptions {
                header_policy: HeaderPolicy {
                    allowlisted: ["x-feature".into()].into(),
                    ..HeaderPolicy::default()
                },
                request_headers: [("X-Feature".into(), "other-behavior".into())].into(),
                ..options()
            },
        ),
    ];
    for mut req in requests {
        let snapshot = serde_json::from_str(&checkpoint).unwrap();
        req.path = GenerationPath::ProviderContinuation(rebind(&req, snapshot, &admission));
        let rejected = model
            .stream(req, &admission, CancellationToken::new())
            .await
            .unwrap_err();
        assert_eq!(rejected.failure.code, "usage_resume_required");
        let evidence = rejected.evidence.unwrap();
        assert_eq!(evidence.dispatch, DispatchEvidence::Dispatched);
        assert_eq!(
            admission.log().last(),
            Some(&BudgetLog::Finished(
                evidence.call_id.clone(),
                Box::new(BudgetDisposition::Reconcile(*evidence)),
            ))
        );
    }
    assert_eq!(model.received().len(), 1);
    assert_eq!(admission.calls(), 1);
}

fn inline_image() -> Content {
    Content::Image {
        media_type: "image/png".into(),
        source: MediaSource::Bytes(BytesValue::Inline(Bytes::from_static(b"image-fragment"))),
        detail: None,
    }
}

#[tokio::test]
async fn continuation_validates_open_media_before_dispatch() {
    let model = ScriptedModel::from_steps([
        vec![
            Step::Emit(ProviderEvent::PartStart {
                id: 0,
                kind: PartKind::Media,
            }),
            Step::Emit(ProviderEvent::PartDelta {
                id: 0,
                delta: PartDelta::Media(inline_image()),
            }),
            suspended(),
        ],
        vec![
            Step::Emit(ProviderEvent::PartEnd { id: 0, value: None }),
            finished(),
        ],
    ]);
    let admission = Admission::default();
    let checkpoint = serde_json::to_value(first_suspension(&model, &admission).await).unwrap();
    let mut foreign = model.profile().route.origin.clone();
    foreign.endpoint_or_deployment = "foreign".into();
    let tampered_media = [
        (Content::Text("not media".into()), serde_json::Value::Null),
        (
            Content::ProviderFile {
                origin: foreign,
                file_id: "foreign-file".into(),
                media_type: None,
                display_name: None,
            },
            serde_json::Value::Null,
        ),
        (
            Content::Image {
                media_type: "image/png".into(),
                source: MediaSource::Bytes(BytesValue::Ref(BlobRef {
                    locator: "unresolved-image".into(),
                    expected_len: 12,
                    integrity: BlobIntegrity::Sha256("unused".into()),
                })),
                detail: None,
            },
            serde_json::Value::Null,
        ),
        (
            Content::Image {
                media_type: "image/png".into(),
                source: MediaSource::Url("https://example.invalid/image".into()),
                detail: None,
            },
            serde_json::json!([1]),
        ),
    ];
    for (content, bytes) in tampered_media {
        let mut tampered = checkpoint.clone();
        tampered["assembler"]["slots"][0]["value"]["Open"]["Media"] =
            serde_json::json!({"content": content, "bytes": bytes});
        let snapshot = serde_json::from_value(tampered).unwrap();
        let mut req = continuation_request(model.profile(), &history(), options());
        req.path = GenerationPath::ProviderContinuation(rebind(&req, snapshot, &admission));
        let rejected = model
            .stream(req, &admission, CancellationToken::new())
            .await
            .unwrap_err();
        assert_eq!(rejected.failure.code, "usage_resume_required");
    }
    assert_eq!(model.received().len(), 1);
    let mut req = continuation_request(model.profile(), &history(), options());
    let snapshot = serde_json::from_value(checkpoint).unwrap();
    req.path = GenerationPath::ProviderContinuation(rebind(&req, snapshot, &admission));
    let resumed = model
        .stream(req, &admission, CancellationToken::new())
        .await
        .unwrap()
        .collect()
        .await;
    let StreamDisposition::Completed(candidate) = resumed.disposition else {
        panic!("expected resumed media completion");
    };
    assert_eq!(candidate.parts, [ResponsePart::Content(inline_image())]);
    assert_eq!(admission.calls(), 1);
}

#[tokio::test]
async fn replay_rejects_changed_projection_without_another_check_or_dispatch() {
    let history_with_value = |value| {
        let mut history = history();
        history.messages.push(Message::Request(ModelRequest {
            parts: vec![RequestPart::UserInput {
                input: InputKey {
                    source: InputSource::new("user"),
                    input_id: InputId::new("input"),
                },
                content: vec![Content::Structured {
                    role: "value".into(),
                    value,
                }],
                annotations: Annotations::new(),
            }],
            annotations: Annotations::new(),
        }));
        history
    };
    let original = history_with_value(serde_json::json!(0.0_f64));
    let changed_number = history_with_value(serde_json::json!(-0.0_f64));
    assert_eq!(original, changed_number);
    let changed_alias = ProjectionOptions {
        requested_id: "different".into(),
        ..options()
    };

    for (changed_history, changed_options) in
        [(&original, changed_alias), (&changed_number, options())]
    {
        let model = ScriptedModel::new([Turn::Reject(DispatchError {
            cause: None,
            failure: Box::new(failure("auth")),
            disposition: DispatchDisposition::ReplayableNeverStarted,
        })]);
        let admission = Admission::default();
        let error = model
            .stream(
                request_with(model.profile(), 0, &original, options()),
                &admission,
                CancellationToken::new(),
            )
            .await
            .unwrap_err();
        let mut changed = request_with(model.profile(), 0, changed_history, changed_options);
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
}

#[tokio::test]
async fn cancellation_during_source_poll_retains_usage_and_native_evidence() {
    let native_start = ProviderEvent::PartStart {
        id: 0,
        kind: PartKind::NativeCall {
            kind: "search".into(),
            provider_call_id: "native".into(),
        },
    };
    let scenarios = [
        (
            vec![],
            usage(1, UsageUpdateMode::Cumulative, Some(9)),
            Some(9),
            None,
        ),
        (vec![], native_start.clone(), None, Some(false)),
        (
            vec![
                native_start,
                ProviderEvent::PartEnd {
                    id: 0,
                    value: Some(PartValue::Json(serde_json::json!({}))),
                },
                ProviderEvent::PartStart {
                    id: 1,
                    kind: PartKind::NativeResult {
                        call: 0,
                        provider_call_id: "native".into(),
                    },
                },
            ],
            ProviderEvent::PartEnd {
                id: 1,
                value: Some(PartValue::Json(serde_json::json!({}))),
            },
            None,
            Some(true),
        ),
    ];
    for (before_cancel, at_cancel, output_tokens, native_result_observed) in scenarios {
        let public_count = before_cancel.len();
        let model = FunctionModel::new(move |_, info| {
            let mut before_cancel = before_cancel.clone().into_iter();
            let mut at_cancel = Some(at_cancel.clone());
            poll_fn(move |_| {
                if let Some(event) = before_cancel.next() {
                    return Poll::Ready(Some(event));
                }
                info.cancel.cancel();
                Poll::Ready(Some(
                    at_cancel.take().expect("source polled after cancellation"),
                ))
            })
        });
        let admission = Admission::default();
        let mut stream = model
            .stream(
                request(model.profile(), 0),
                &admission,
                CancellationToken::new(),
            )
            .await
            .unwrap();
        for _ in 0..public_count {
            assert!(matches!(
                stream.next().await,
                Some(ModelStreamEvent::PartStart { .. } | ModelStreamEvent::PartEnd { .. })
            ));
        }
        assert!(
            matches!(stream.next().await, Some(ModelStreamEvent::Interrupted(failure)) if failure.code == "model_cancelled")
        );
        let outcome = stream.collect().await;
        assert_eq!(
            outcome.evidence.usage.usage.counts.output_tokens,
            output_tokens
        );
        let StreamDisposition::Interrupted { native_effects, .. } = outcome.disposition else {
            panic!("cancellation must win the public terminal");
        };
        assert_eq!(native_effects, outcome.evidence.native_effects);
        assert_eq!(
            native_effects.len(),
            usize::from(native_result_observed.is_some())
        );
        assert_eq!(
            native_effects.first().map(|effect| effect.result_observed),
            native_result_observed
        );
        assert_eq!(
            admission.log(),
            [BudgetLog::Finished(
                outcome.evidence.call_id.clone(),
                Box::new(BudgetDisposition::Reconcile(outcome.evidence)),
            )]
        );
    }
}

#[tokio::test]
async fn first_terminal_drops_adapter_source_before_pause_and_second_terminal() {
    let (mut barrier, waiter) = StepBarrier::pair();
    let model = ScriptedModel::from_steps([vec![finished(), Step::Pause(waiter), suspended()]]);
    let admission = Admission::default();
    let mut stream = model
        .stream(
            request(model.profile(), 0),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(matches!(
        poll!(stream.next()),
        Poll::Ready(Some(ModelStreamEvent::Finished {
            reason: FinishReason::Stop,
            ..
        }))
    ));
    assert!(matches!(
        poll!(pin!(barrier.arrived())),
        Poll::Ready(Err(_))
    ));
    assert!(stream.next().await.is_none());
    let outcome = stream.collect().await;
    assert!(matches!(
        outcome.disposition,
        StreamDisposition::Completed(_)
    ));
    assert_eq!(
        admission.log(),
        [BudgetLog::Finished(
            outcome.evidence.call_id.clone(),
            Box::new(BudgetDisposition::Settle(outcome.evidence)),
        )]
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
