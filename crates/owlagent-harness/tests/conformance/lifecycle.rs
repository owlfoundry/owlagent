use std::{
    future::pending,
    sync::Arc,
    time::{Duration, Instant},
};

use owlagent_core::{BytesValue, SafeFailure};
use owlagent_harness::{
    AgentBuilder,
    capability::{CapabilityBinding, CapabilityId, CapabilityState, Namespace, StateCodec},
    composition::ModelCostPolicy,
    run::{EgressPolicy, ModelBinding, RunBindings, RunDisposition, RunOverrides},
    testing::TestRunContext,
};
use owlagent_model::{CancellationToken, testing::TestModel};
use tokio::sync::Barrier;

use crate::common::{Events, TestCapability, bindings, failure, identity, text_builder};

struct InlineCodec;

impl StateCodec for InlineCodec {
    fn version(&self) -> u32 {
        1
    }
    fn validate(&self, ns: &Namespace) -> Result<(), SafeFailure> {
        if matches!(ns.payload, BytesValue::Inline(_)) {
            Ok(())
        } else {
            Err(failure("not_inline"))
        }
    }
}

#[tokio::test]
async fn overlapping_runs_isolate_scratch_and_state_while_attempts_reuse_bindings() {
    let barrier = Arc::new(Barrier::new(2));
    let events = Events::default();
    let mut owner = TestCapability::new("isolated", &events);
    owner.requirements.dependencies = true;
    owner.codec = Some(Arc::new(InlineCodec));
    owner.bind = Some(Box::new(|cx| {
        assert_eq!(
            cx.state().unwrap().payload,
            BytesValue::Inline("prior".into())
        );
        Ok(CapabilityBinding::new(cx.deps::<String>().unwrap().clone()))
    }));
    owner.enter = Some(Box::new(move |mut cx| {
        let barrier = barrier.clone();
        Box::pin(async move {
            let id = cx.identity().run_id.as_str().to_owned();
            assert_eq!(cx.deps::<String>(), Some(&id));
            cx.scratch::<String>().unwrap().push_str("-entered");
            let mut candidate = cx.state().unwrap().clone();
            candidate.payload = BytesValue::Inline(id.clone().into());
            cx.write_state(candidate)?;
            barrier.wait().await;
            assert_eq!(cx.scratch::<String>().unwrap(), &format!("{id}-entered"));
            assert_eq!(cx.state().unwrap().payload, BytesValue::Inline(id.into()));
            Ok(())
        })
    }));
    owner.exit = Some(Box::new(|mut cx, _| {
        Box::pin(async move {
            let id = cx.identity().run_id.as_str().to_owned();
            assert_eq!(cx.scratch::<String>().unwrap(), &format!("{id}-entered"));
            assert_eq!(cx.state().unwrap().payload, BytesValue::Inline(id.into()));
            Ok(())
        })
    }));
    let agent = AgentBuilder::new("concurrent")
        .deps::<String>()
        .cost_policy(ModelCostPolicy::Disabled)
        .text_output()
        .capability_arc(Arc::new(owner))
        .build()
        .unwrap();
    let id = CapabilityId::new("isolated");
    let previous = CapabilityState::new([Namespace {
        id: id.clone(),
        version: 1,
        payload: BytesValue::Inline("prior".into()),
        refs: vec![],
    }])
    .unwrap();
    let bind = |run: &str| {
        TestRunContext::bind_typed(
            &agent,
            run.to_owned(),
            bindings(run),
            RunOverrides::default(),
            &previous,
        )
        .unwrap()
    };
    let (first, second) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(
            Box::pin(bind("first").enter()),
            Box::pin(bind("second").enter())
        )
    })
    .await
    .unwrap();
    for (entered, label) in [(first.unwrap(), "first"), (second.unwrap(), "second")] {
        let deps1 = entered.attempt().deps::<String>().unwrap();
        let deps2 = entered.attempt().deps::<String>().unwrap();
        assert!(std::ptr::eq(deps1, deps2));
        assert_eq!(deps2, label);
        assert_eq!(
            entered.state().get(&id).unwrap().payload,
            BytesValue::Inline(label.into())
        );
        let result = entered.exit(RunDisposition::Completed).await;
        assert_eq!(result.outcome().disposition(), &RunDisposition::Completed);
    }
    let log = events.get();
    for event in ["bind:isolated", "enter:isolated", "exit:isolated"] {
        assert_eq!(log.iter().filter(|line| line.as_str() == event).count(), 2);
    }
    assert_eq!(
        previous.get(&id).unwrap().payload,
        BytesValue::Inline("prior".into())
    );
}

#[tokio::test]
async fn partial_entry_unwinds_only_successes_and_preserves_primary_failure() {
    let events = Events::default();
    let mut a = TestCapability::new("A", &events);
    a.exit = Some(Box::new(|_, reason| {
        Box::pin(async move {
            assert!(
                matches!(reason, RunDisposition::Failed(error) if error.code == "entry_failed")
            );
            Err(failure("cleanup_failed"))
        })
    }));
    let mut b = TestCapability::new("B", &events);
    b.enter = Some(Box::new({
        let events = events.clone();
        move |_| {
            events.push("B:partial_cleanup");
            Box::pin(async { Err(failure("entry_failed")) })
        }
    }));
    let agent = text_builder()
        .capability_arc(Arc::new(a))
        .capability_arc(Arc::new(b))
        .capability_arc(Arc::new(TestCapability::new("C", &events)))
        .build()
        .unwrap();
    let result = TestRunContext::bind(
        agent.definition(),
        bindings("partial"),
        RunOverrides::default(),
        &CapabilityState::default(),
    )
    .unwrap()
    .enter()
    .await
    .err()
    .unwrap();
    assert_eq!(
        result.outcome().disposition(),
        &RunDisposition::Failed(failure("entry_failed"))
    );
    assert_eq!(
        result.outcome().cleanup_issues()[0].failure.code,
        "cleanup_failed"
    );
    assert_eq!(
        result.outcome().cleanup_issues()[0].owner,
        CapabilityId::new("A")
    );
    assert_eq!(
        events.get(),
        [
            "bind:A",
            "bind:B",
            "bind:C",
            "enter:A",
            "enter:B",
            "B:partial_cleanup",
            "exit:A"
        ]
    );
}

#[tokio::test]
async fn cancellation_during_entry_still_runs_bounded_cleanup() {
    let events = Events::default();
    let token = CancellationToken::new();
    let mut a = TestCapability::new("A", &events);
    a.exit = Some(Box::new(|cx, reason| {
        Box::pin(async move {
            assert_eq!(reason, &RunDisposition::Cancelled);
            assert!(!cx.cancellation().is_cancelled());
            assert!(cx.deadline().unwrap() > Instant::now());
            tokio::task::yield_now().await;
            Err(failure("cleanup_failed"))
        })
    }));
    let mut b = TestCapability::new("B", &events);
    b.enter = Some(Box::new({
        let (events, token) = (events.clone(), token.clone());
        move |_| {
            let (events, token) = (events.clone(), token.clone());
            Box::pin(async move {
                struct PartialEntry(Events);
                impl Drop for PartialEntry {
                    fn drop(&mut self) {
                        self.0.push("B:partial_cleanup");
                    }
                }
                let _acquisition = PartialEntry(events);
                token.cancel();
                pending().await
            })
        }
    }));
    let agent = text_builder()
        .capability_arc(Arc::new(a))
        .capability_arc(Arc::new(b))
        .capability_arc(Arc::new(TestCapability::new("C", &events)))
        .build()
        .unwrap();
    let bindings = RunBindings::new(
        identity("cancelled"),
        ModelBinding::new(Arc::new(TestModel::new()), EgressPolicy::LocalOnly),
        Arc::new(|_, _| true),
        token,
    );
    let result = TestRunContext::bind(
        agent.definition(),
        bindings,
        RunOverrides::default(),
        &CapabilityState::default(),
    )
    .unwrap()
    .enter()
    .await
    .err()
    .unwrap();
    assert_eq!(result.outcome().disposition(), &RunDisposition::Cancelled);
    assert_eq!(
        result.outcome().cleanup_issues()[0].failure.code,
        "cleanup_failed"
    );
    assert_eq!(
        events.get(),
        [
            "bind:A",
            "bind:B",
            "bind:C",
            "enter:A",
            "enter:B",
            "B:partial_cleanup",
            "exit:A"
        ]
    );
}

#[tokio::test]
async fn cleanup_issues_accumulate_and_required_failures_only_replace_clean_dispositions() {
    let events = Events::default();
    let make = |id: &str, code, required| {
        let mut cap = TestCapability::new(id, &events);
        cap.requirements.cleanup_required = required;
        cap.exit = Some(Box::new(move |_, _| {
            Box::pin(async move { Err(failure(code)) })
        }));
        Arc::new(cap)
    };
    let agent = text_builder()
        .capability_arc(make("required", "required_failed", true))
        .capability_arc(make("best-effort", "diagnostic_failed", false))
        .build()
        .unwrap();
    for (candidate, final_result) in [
        (
            RunDisposition::Completed,
            RunDisposition::Failed(failure("required_failed")),
        ),
        (
            RunDisposition::Suspended,
            RunDisposition::Failed(failure("required_failed")),
        ),
        (RunDisposition::Cancelled, RunDisposition::Cancelled),
        (
            RunDisposition::Failed(failure("primary")),
            RunDisposition::Failed(failure("primary")),
        ),
    ] {
        let run = TestRunContext::bind(
            agent.definition(),
            bindings("cleanup"),
            RunOverrides::default(),
            &CapabilityState::default(),
        )
        .unwrap()
        .enter()
        .await
        .unwrap();
        let outcome = run.exit(candidate).await;
        assert_eq!(outcome.outcome().disposition(), &final_result);
        let issues: Vec<_> = outcome
            .outcome()
            .cleanup_issues()
            .iter()
            .map(|issue| {
                (
                    issue.owner.as_str(),
                    issue.required,
                    issue.failure.code.as_str(),
                )
            })
            .collect();
        assert_eq!(
            issues,
            [
                ("best-effort", false, "diagnostic_failed"),
                ("required", true, "required_failed")
            ]
        );
    }
    let optional = text_builder()
        .capability_arc(make("optional", "optional_failed", false))
        .build()
        .unwrap();
    let outcome = TestRunContext::bind(
        optional.definition(),
        bindings("optional"),
        RunOverrides::default(),
        &CapabilityState::default(),
    )
    .unwrap()
    .enter()
    .await
    .unwrap()
    .exit(RunDisposition::Completed)
    .await;
    assert_eq!(outcome.outcome().disposition(), &RunDisposition::Completed);
    assert_eq!(outcome.outcome().cleanup_issues().len(), 1);
}

#[tokio::test]
async fn a_stalled_exit_does_not_consume_earlier_owners_cleanup_time() {
    let events = Events::default();
    let mut first = TestCapability::new("first", &events);
    first.exit = Some(Box::new(|cx, _| {
        Box::pin(async move {
            assert!(!cx.cancellation().is_cancelled());
            tokio::task::yield_now().await;
            Ok(())
        })
    }));
    let mut stalled = TestCapability::new("stalled", &events);
    stalled.exit = Some(Box::new(|_, _| Box::pin(pending())));
    let agent = text_builder()
        .capability_arc(Arc::new(first))
        .capability_arc(Arc::new(stalled))
        .build()
        .unwrap();
    let entered = TestRunContext::bind(
        agent.definition(),
        bindings("timeout"),
        RunOverrides::default(),
        &CapabilityState::default(),
    )
    .unwrap()
    .enter()
    .await
    .unwrap();
    let outcome = tokio::time::timeout(
        Duration::from_secs(7),
        entered.exit(RunDisposition::Completed),
    )
    .await
    .unwrap();
    assert!(
        events
            .get()
            .ends_with(&["exit:stalled".into(), "exit:first".into()])
    );
    assert_eq!(outcome.outcome().cleanup_issues().len(), 1);
    let issue = &outcome.outcome().cleanup_issues()[0];
    assert_eq!(issue.owner.as_str(), "stalled");
    assert_eq!(issue.failure.code, "capability_cleanup_timeout");
    assert_eq!(
        outcome.outcome().disposition(),
        &RunDisposition::Failed(issue.failure.clone())
    );
}
