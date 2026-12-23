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

fn mixed(names: &[&str]) -> Vec<Step> {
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
    let agent = builder()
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
    let restored = agent
        .run_from(
            (),
            RestoreRequest::new(Arc::new(cut)),
            bindings,
            RunOverrides::default(),
        )
        .await
        .unwrap();
    assert_eq!(restored.output.as_deref(), Some("restored output"));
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
