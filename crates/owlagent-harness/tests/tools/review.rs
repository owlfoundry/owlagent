use std::time::Duration;

use futures_util::StreamExt;
use owlagent_core::ModelUsageSource;
use owlagent_harness::{
    HarnessRunEvent,
    run::{BudgetLimits, HarnessObservation, HostConfiguration, RunLimits},
    tools::ToolReviewer,
};
use owlagent_model::{
    AdmittedGeneration, GenerationAdmission, GenerationAdmissionRequest, ModelFuture,
    testing::StepBarrier,
};

use super::*;

fn reviewed(
    decode: &Arc<AtomicUsize>,
    dispatch: &Arc<AtomicUsize>,
    default_value: bool,
    forwarded: bool,
) -> Agent<(), String> {
    let mut d = ToolDeclaration::new(
        "reviewed",
        json!({"type":"object","properties":{"value":{"type":"integer"},"secret":{"type":"string"}}}),
    );
    d.permission = PermissionMode::Review;
    if forwarded {
        group(&mut d);
    }
    let decode = decode.clone();
    let dispatch = dispatch.clone();
    let tool = Tool::standalone(
        d,
        move |mut value| {
            decode.fetch_add(1, Ordering::SeqCst);
            if default_value && value.get("value").is_none() {
                value["value"] = json!(17);
            }
            Ok(value)
        },
        None,
        move |_: Value, _| {
            dispatch.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        },
        |()| Ok(vec![Content::Text("safe result".into())]),
    )
    .review_arguments(|args| json!({ "value": args["value"] }));
    builder().tool(tool).build().unwrap()
}

#[tokio::test]
async fn coverage_rechecks_validated_default_without_decoding_twice_or_leaking_review_history() {
    for (second, expected_calls) in [("high", 0), ("low", 1)] {
        let decode = Arc::new(AtomicUsize::new(0));
        let dispatch = Arc::new(AtomicUsize::new(0));
        let agent = reviewed(&decode, &dispatch, true, true);
        let model = model([
            argument_turn(
                "call_tool",
                &json!({"group":"files_","name":"reviewed","arguments":{"secret":"hidden-credential"}}),
            ),
            text(r#"{"risk":"low","reason":"internal-review-only"}"#),
            text(&format!(
                r#"{{"risk":"{second}","reason":"internal-review-only"}}"#
            )),
            text("done"),
        ]);
        let host =
            TestHost::new(model.clone()).with_execution(Arc::new(TestExecution::default()), false);
        let mut stream = agent.stream(
            (),
            input(),
            host.bindings()
                .0
                .with_tool_reviewer(ToolReviewer::default()),
            RunOverrides::default(),
        );
        let result = loop {
            match stream.next().await.unwrap() {
                HarnessRunEvent::Observation {
                    observation: HarnessObservation::ModelTextDelta { text, .. },
                    ..
                } => assert!(!text.contains("internal-review-only")),
                HarnessRunEvent::Result(event) => break event.result,
                HarnessRunEvent::Observation { .. } => (),
            }
        };
        assert_eq!(result.output.as_deref(), Some("done"));
        assert_eq!(decode.load(Ordering::SeqCst), 1);
        assert_eq!(dispatch.load(Ordering::SeqCst), expected_calls);
        let received = model.received();
        for (request, _) in &received[1..3] {
            assert_eq!(request.tools(), []);
            let history = serde_json::to_string(request.history()).unwrap();
            assert!(!history.contains("hidden-credential"));
            assert!(!history.contains("primary-only-task"));
            assert!(history.contains("tool/native/reviewed"));
        }
        assert!(
            serde_json::to_string(received[2].0.history())
                .unwrap()
                .contains("17")
        );
        assert!(
            !serde_json::to_string(received[3].0.history())
                .unwrap()
                .contains("internal-review-only")
        );
        let reviews: Vec<_> = result
            .usage_snapshot
            .records
            .iter()
            .filter(|record| record.source == ModelUsageSource::Review)
            .collect();
        assert_eq!(reviews.len(), 2);
        assert_ne!(reviews[0].call_id, reviews[1].call_id);
        assert_eq!(reviews[0].tool, reviews[1].tool);
        assert_eq!(reviews[0].tool.as_ref().unwrap().path.len(), 2);
        if expected_calls == 0 {
            assert!(
                matches!(disposition(&reply_group(&result, 0)[0]), CallDisposition::Denied { reason } if reason == "tool_review_denied")
            );
        }
    }
}

pub(super) struct BlockReview(pub(super) TestHost);
impl GenerationAdmission for BlockReview {
    fn admit(
        &self,
        request: GenerationAdmissionRequest,
    ) -> ModelFuture<'_, Result<AdmittedGeneration, SafeFailure>> {
        if request.reason == NewGenerationReason::Review {
            Box::pin(async { Err(failure("reject_review_generation")) })
        } else {
            self.0.admit(request)
        }
    }
}

#[tokio::test]
async fn host_review_admission_failure_is_terminal_and_bypasses_policy_fallback() {
    let decode = Arc::new(AtomicUsize::new(0));
    let dispatch = Arc::new(AtomicUsize::new(0));
    let agent = reviewed(&decode, &dispatch, false, false);
    let model = model([argument_turn("reviewed", &json!({}))]);
    let host =
        TestHost::new(model.clone()).with_execution(Arc::new(TestExecution::default()), false);
    let bindings = host
        .bindings()
        .0
        .with_tool_reviewer(ToolReviewer::default())
        .with_model_call_check(Arc::new(BlockReview(host)));
    let result = agent
        .run((), input(), bindings, RunOverrides::default())
        .await
        .unwrap();
    assert!(
        matches!(result.outcome.disposition(), RunDisposition::Failed(error) if error.code == "model_call_check_failed")
    );
    assert_eq!(model.received().len(), 1);
    assert_eq!(decode.load(Ordering::SeqCst), 0);
    assert_eq!(dispatch.load(Ordering::SeqCst), 0);
}

#[tokio::test(start_paused = true)]
async fn review_timeout_uses_failure_policy_without_emitting_its_interrupted_prefix() {
    let decode = Arc::new(AtomicUsize::new(0));
    let dispatch = Arc::new(AtomicUsize::new(0));
    let agent = reviewed(&decode, &dispatch, false, false);
    let (_barrier, pause) = StepBarrier::pair();
    let mut steps = text("private review prefix");
    steps[2] = Step::Pause(pause);
    let model = model([argument_turn("reviewed", &json!({})), steps, text("done")]);
    let host = TestHost::new(model).with_execution(Arc::new(TestExecution::default()), false);
    let result = agent
        .run(
            (),
            input(),
            host.bindings().0.with_tool_reviewer(ToolReviewer {
                timeout: Duration::from_secs(1),
                ..ToolReviewer::default()
            }),
            RunOverrides::default(),
        )
        .await
        .unwrap();
    assert_eq!(result.output.as_deref(), Some("done"));
    assert!(matches!(
        disposition(&reply_group(&result, 0)[0]),
        CallDisposition::Denied { .. }
    ));
    assert_eq!(decode.load(Ordering::SeqCst), 0);
    assert_eq!(dispatch.load(Ordering::SeqCst), 0);
    assert!(
        !serde_json::to_string(&result.history)
            .unwrap()
            .contains("private review prefix")
    );
    assert_eq!(
        result
            .usage_snapshot
            .records
            .iter()
            .filter(|record| record.source == ModelUsageSource::Review)
            .count(),
        1
    );
}

#[tokio::test]
async fn review_utilizes_the_primary_generation_budget() {
    let decode = Arc::new(AtomicUsize::new(0));
    let dispatch = Arc::new(AtomicUsize::new(0));
    let agent = reviewed(&decode, &dispatch, false, false);
    let model = model([
        argument_turn("reviewed", &json!({})),
        text(r#"{"risk":"low"}"#),
    ]);
    let host = TestHost::new(model).with_execution(Arc::new(TestExecution::default()), false);
    let config = HostConfiguration {
        limits: RunLimits {
            budget: BudgetLimits {
                requests: Some(2),
                ..BudgetLimits::default()
            },
            ..RunLimits::default()
        },
        ..HostConfiguration::default()
    };
    let result = agent
        .run(
            (),
            input(),
            host.bindings()
                .0
                .with_tool_reviewer(ToolReviewer::default())
                .with_host_configuration(config),
            RunOverrides::default(),
        )
        .await
        .unwrap();
    assert!(
        matches!(result.outcome.disposition(), RunDisposition::Failed(error) if error.code == "usage_limit_exceeded")
    );
    assert_eq!(decode.load(Ordering::SeqCst), 0);
    assert_eq!(dispatch.load(Ordering::SeqCst), 0);
    assert_eq!(result.usage.requests, 2);
}

struct RejectReviewAck;

impl owlagent_harness::usage::UsageDeltaReporter for RejectReviewAck {
    fn report_delta(
        &self,
        writer: owlagent_core::RunId,
        after_sequence: u64,
        scope: owlagent_core::UsageScope,
        records: Vec<owlagent_core::ModelUsageRecord>,
    ) -> ModelFuture<'_, Result<owlagent_harness::usage::UsageAck, SafeFailure>> {
        let review = records
            .iter()
            .any(|record| record.source == ModelUsageSource::Review);
        Box::pin(async move {
            Ok(owlagent_harness::usage::UsageAck {
                writer,
                after_sequence: after_sequence + u64::from(review),
                scope,
            })
        })
    }
}

#[tokio::test]
async fn required_review_ack_failure_stops_before_validation_and_dispatch() {
    let decode = Arc::new(AtomicUsize::new(0));
    let dispatch = Arc::new(AtomicUsize::new(0));
    let agent = reviewed(&decode, &dispatch, false, false);
    let model = model([
        argument_turn("reviewed", &json!({})),
        text(r#"{"risk":"low"}"#),
    ]);
    let host =
        TestHost::new(model.clone()).with_execution(Arc::new(TestExecution::default()), false);
    let bindings = host
        .bindings()
        .0
        .with_tool_reviewer(ToolReviewer::default())
        .with_usage_delta_reporter(Arc::new(RejectReviewAck))
        .with_host_configuration(HostConfiguration {
            require_usage_reporting: true,
            ..HostConfiguration::default()
        });
    let result = agent
        .run((), input(), bindings, RunOverrides::default())
        .await
        .unwrap();
    assert!(
        matches!(result.outcome.disposition(), RunDisposition::Failed(error) if error.code == "usage_report_failed")
    );
    assert_eq!(model.received().len(), 2);
    assert_eq!(result.pending.acknowledged_through, 1);
    assert_eq!(decode.load(Ordering::SeqCst), 0);
    assert_eq!(dispatch.load(Ordering::SeqCst), 0);
}

struct PendingReview(TestHost);

impl GenerationAdmission for PendingReview {
    fn admit(
        &self,
        request: GenerationAdmissionRequest,
    ) -> ModelFuture<'_, Result<AdmittedGeneration, SafeFailure>> {
        if request.reason == NewGenerationReason::Review {
            Box::pin(std::future::pending())
        } else {
            self.0.admit(request)
        }
    }
}

#[tokio::test(start_paused = true)]
async fn unfenced_review_timeout_is_fatal_and_preserves_pending_admission() {
    let dispatch = Arc::new(AtomicUsize::new(0));
    let mut tool = ToolDeclaration::new("work", json!({"type":"object"}));
    tool.permission = PermissionMode::Review;
    let agent = builder()
        .output(output_contract())
        .tool(counting_tool(tool, &dispatch, true))
        .build()
        .unwrap();
    let model = model([super::batch::mixed(&["work"])]);
    let host =
        TestHost::new(model.clone()).with_execution(Arc::new(TestExecution::default()), false);
    let bindings = host
        .bindings()
        .0
        .with_model_call_check(Arc::new(PendingReview(host)))
        .with_tool_reviewer(ToolReviewer {
            timeout: Duration::from_secs(1),
            ..ToolReviewer::default()
        });
    let result = agent
        .run((), input(), bindings, RunOverrides::default())
        .await
        .unwrap();
    assert!(
        matches!(result.outcome.disposition(), RunDisposition::Failed(error) if error.code == "model_call_check_failed")
    );
    assert_eq!(result.pending.unfenced.len(), 1);
    assert!(result.pending.unfenced[0].1.is_none());
    assert_eq!(model.received().len(), 1);
    assert_eq!(dispatch.load(Ordering::SeqCst), 0);
    assert_eq!(
        disposition(&reply_group(&result, 0)[0]),
        &CallDisposition::Output(OutputSettlement::Suppressed)
    );
}
