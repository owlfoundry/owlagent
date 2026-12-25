use std::{collections::BTreeMap, sync::Mutex};

use owlagent_core::{CallReply, EffectDisposition, RetryPromptSource, TerminalEffectOutcome};
use owlagent_harness::{
    checkpoint::BoundaryKind,
    run::RunIdentity,
    testing::{CutFault, TestCheckpoints},
    tools::{EffectEvidence, EffectGate, EffectIntent, EffectOwner, GateDecision},
};
use owlagent_model::ModelFuture;

use super::*;

struct CorrectBeforeDispatch;

impl EffectGate for CorrectBeforeDispatch {
    fn before_effect<'a>(
        &'a self,
        intent: &'a EffectIntent,
    ) -> ModelFuture<'a, Result<GateDecision, SafeFailure>> {
        let EffectOwner::Tool { occurrence, .. } = &intent.effect.owner else {
            panic!("expected original tool intent");
        };
        let call = occurrence.call.clone();
        Box::pin(async move {
            Ok(GateDecision::Existing(EffectEvidence {
                disposition: EffectDisposition::NotDispatched,
                reply: Some(Arc::new(CallReply::Retry {
                    call,
                    source: RetryPromptSource::Validator,
                    content: vec![Content::Text("original prompt".into())],
                    annotations: BTreeMap::new(),
                })),
            }))
        })
    }

    fn record<'a>(
        &'a self,
        _: &'a EffectIntent,
        _: EffectEvidence,
    ) -> ModelFuture<'a, Result<(), SafeFailure>> {
        panic!("existing evidence is not another dispatch")
    }

    fn reconcile<'a>(
        &'a self,
        _: &'a RunIdentity,
        _: &'a EffectIntent,
    ) -> ModelFuture<'a, Result<EffectEvidence, SafeFailure>> {
        panic!("the existing evidence is definitive")
    }
}

#[tokio::test]
async fn gate_retry_spends_the_actual_target_budget_and_suppresses_every_output() {
    for proxy in [false, true] {
        for limit in [0, 1] {
            let dispatch = Arc::new(AtomicUsize::new(0));
            let checks = Arc::new(AtomicUsize::new(0));
            let output = OutputContract::new(
                output_schema(),
                |_| Ok("ignored".to_owned()),
                {
                    let checks = checks.clone();
                    move |_| {
                        checks.fetch_add(1, Ordering::SeqCst);
                        Ok(())
                    }
                },
                |_| None,
            );
            let mut tool = ToolDeclaration::new("work", json!({"type":"object"}));
            tool.retry_limit = limit;
            if proxy {
                group(&mut tool);
            }
            let agent = builder()
                .output(output)
                .tool(counting_tool(tool, &dispatch, true))
                .build()
                .unwrap();
            let (name, args) = if proxy {
                (
                    "call_tool",
                    json!({"group":"files_","name":"work","arguments":{}}),
                )
            } else {
                ("work", json!({}))
            };
            let turn = || {
                vec![
                    call(0, "answer", true),
                    close(0, &json!({"answer":"otherwise success"})),
                    call(1, name, false),
                    close(1, &args),
                    call(2, "answer", true),
                    close(2, &json!({"answer":"also suppressed"})),
                    finish(FinishReason::ToolRequest),
                ]
            };
            let host = TestHost::new(model((0..=limit).map(|_| turn())))
                .with_execution(Arc::new(TestExecution::default()), false);
            let result = agent
                .run(
                    (),
                    input(),
                    host.bindings()
                        .0
                        .with_effect_gate(Arc::new(CorrectBeforeDispatch)),
                    RunOverrides::default(),
                )
                .await
                .unwrap();
            assert!(
                matches!(result.outcome.disposition(), RunDisposition::Failed(error) if error.code == "tool_retry_limit")
            );
            assert_eq!(dispatch.load(Ordering::SeqCst), 0);
            assert_eq!(checks.load(Ordering::SeqCst), 0);
            for index in 0..=limit as usize {
                let replies = reply_group(&result, index);
                for output in [&replies[0], &replies[2]] {
                    assert_eq!(
                        disposition(output),
                        &CallDisposition::Output(OutputSettlement::Suppressed)
                    );
                }
                if index == 0 && limit == 1 {
                    assert!(
                        matches!(&replies[1], RequestPart::RetryPrompt {call: Some(call), content, ..} if call.ordinal == 1 && *content == [Content::Text("original prompt".into())])
                    );
                } else {
                    assert!(
                        matches!(disposition(&replies[1]), CallDisposition::Failed(error) if error.code == "tool_retry_limit")
                    );
                }
            }
            let cut = result.checkpoint.latest_candidate().unwrap();
            assert_eq!(
                cut.state().tool_corrections["target:tool/native/work"],
                limit
            );
            super::sdk::assert_valid_cut_and_public_history(&result);
        }
    }
}

struct ExhaustedBatchGate {
    core: Arc<TestExecution>,
    sibling_dispatched: bool,
    checkpoints: Option<Arc<TestCheckpoints>>,
    sibling_ready: tokio::sync::Notify,
    release_sibling: tokio::sync::Notify,
}

impl EffectGate for ExhaustedBatchGate {
    fn before_effect<'a>(
        &'a self,
        intent: &'a EffectIntent,
    ) -> ModelFuture<'a, Result<GateDecision, SafeFailure>> {
        Box::pin(async move {
            if intent.effect.method == "correct" {
                if let Some(checkpoints) = &self.checkpoints {
                    checkpoints.wait_for_pause().await;
                } else {
                    self.sibling_ready.notified().await;
                }
                self.release_sibling.notify_one();
                return CorrectBeforeDispatch.before_effect(intent).await;
            }
            assert_eq!(intent.effect.method, "store");
            if !self.sibling_dispatched {
                if let Some(checkpoints) = &self.checkpoints {
                    checkpoints.fault_next(BoundaryKind::BeforeEffect, CutFault::Pause);
                }
                self.sibling_ready.notify_one();
                self.release_sibling.notified().await;
            }
            self.core.before_effect(intent).await
        })
    }

    fn record<'a>(
        &'a self,
        intent: &'a EffectIntent,
        evidence: EffectEvidence,
    ) -> ModelFuture<'a, Result<(), SafeFailure>> {
        Box::pin(async move {
            let result = self.core.record(intent, evidence).await;
            if let Some(checkpoints) = &self.checkpoints {
                checkpoints.resume_publish();
            }
            result
        })
    }

    fn reconcile<'a>(
        &'a self,
        caller: &'a RunIdentity,
        intent: &'a EffectIntent,
    ) -> ModelFuture<'a, Result<EffectEvidence, SafeFailure>> {
        self.core.reconcile(caller, intent)
    }
}

#[tokio::test(start_paused = true)]
async fn exhausted_gate_retry_stops_pending_dispatch_but_keeps_started_sibling_result() {
    for (sibling_dispatched, checkpoint_wait) in [(false, false), (true, false), (false, true)] {
        let (reads, export, uri) = super::objects::counted_export("tool/native/store").await;
        let execution = Arc::new(TestExecution::default());
        let mut correct = ToolDeclaration::new("correct", json!({"type":"object"}));
        correct.retry_limit = 0;
        let never = Arc::new(AtomicUsize::new(0));
        let calls = Arc::new(AtomicUsize::new(0));
        let mut turn = vec![
            call(0, "answer", true),
            close(0, &json!({"answer":"not selected"})),
            call(1, "correct", false),
            close(1, &json!({})),
            call(2, "store", false),
            close(2, &json!({"field":uri})),
            call(3, "answer", true),
            close(3, &json!({"answer":"also not selected"})),
        ];
        if checkpoint_wait {
            turn.extend([call(4, "later", false), close(4, &json!({}))]);
        }
        turn.push(finish(FinishReason::ToolRequest));
        let model = model([turn]);
        let host = TestHost::new(model.clone()).with_execution(execution.clone(), false);
        let gate = Arc::new(ExhaustedBatchGate {
            core: execution.clone(),
            sibling_dispatched,
            checkpoints: checkpoint_wait.then(|| host.checkpoints()),
            sibling_ready: tokio::sync::Notify::new(),
            release_sibling: tokio::sync::Notify::new(),
        });
        let agent = builder()
            .output(output_contract())
            .tool(counting_tool(correct, &never, true))
            .tool(counting_tool(
                ToolDeclaration::new("later", json!({"type":"object"})),
                &never,
                true,
            ))
            .tool(object_sibling(&calls, &gate))
            .build()
            .unwrap();
        let bindings = if checkpoint_wait {
            host.checkpoint_bindings()
        } else {
            host.bindings()
        };
        let result = agent
            .run(
                (),
                input(),
                bindings
                    .0
                    .with_effect_gate(gate)
                    .with_tool_object_export(export),
                RunOverrides::default(),
            )
            .await
            .unwrap();
        assert!(
            matches!(result.outcome.disposition(), RunDisposition::Failed(error) if error.code == "tool_retry_limit"),
            "dispatched={sibling_dispatched}, checkpoint_wait={checkpoint_wait}, outcome={:?}, replies={:?}",
            result.outcome.disposition(),
            reply_group(&result, 0)
        );
        assert_eq!(model.received().len(), 1);
        assert_eq!(never.load(Ordering::SeqCst), 0);
        assert_eq!(
            calls.load(Ordering::SeqCst),
            usize::from(sibling_dispatched)
        );
        assert_eq!(reads(), usize::from(sibling_dispatched));
        let replies = reply_group(&result, 0);
        for output in [&replies[0], &replies[3]] {
            assert_eq!(
                disposition(output),
                &CallDisposition::Output(OutputSettlement::Suppressed)
            );
        }
        let ledger = execution
            .ordering(&result.history.scope.thread_id)
            .snapshot();
        if checkpoint_wait {
            assert_eq!(
                ledger.entries[2].operations[0].disposition,
                Some(EffectDisposition::NotDispatched)
            );
        }
        assert_sibling_result(
            &replies[2],
            ledger.entries[1].operations[0].disposition,
            sibling_dispatched,
        );
    }
}

fn object_sibling(calls: &Arc<AtomicUsize>, gate: &Arc<ExhaustedBatchGate>) -> Tool<()> {
    let mut sibling = ToolDeclaration::new("store", json!({"type":"object"}));
    sibling.supports_object_refs = true;
    let invoke = calls.clone();
    let handler_gate = gate.clone();
    Tool::standalone(
        sibling,
        |args| {
            serde_json::from_value::<BTreeMap<String, String>>(args).map_err(|_| failure("decode"))
        },
        Some(|args: &mut BTreeMap<String, String>, visit| {
            visit(args.get_mut("field").unwrap());
        }),
        move |args, _| {
            invoke.fetch_add(1, Ordering::SeqCst);
            assert_eq!(args["field"], "YWJjZGVmZ2hpamtsbW5v");
            let gate = handler_gate.clone();
            Box::pin(async move {
                assert!(gate.sibling_dispatched);
                gate.sibling_ready.notify_one();
                gate.release_sibling.notified().await;
                Ok(())
            })
        },
        |()| Ok(vec![Content::Text("sibling returned".into())]),
    )
}

fn assert_sibling_result(
    reply: &RequestPart,
    effect: Option<EffectDisposition>,
    sibling_dispatched: bool,
) {
    if sibling_dispatched {
        assert_eq!(
            effect,
            Some(EffectDisposition::Terminal {
                outcome: TerminalEffectOutcome::Succeeded
            })
        );
        assert!(
            matches!(reply, RequestPart::ToolReturn(part) if part.disposition == CallDisposition::Returned && part.content == [Content::Text("sibling returned".into())])
        );
    } else {
        assert_eq!(effect, Some(EffectDisposition::NotDispatched));
        assert!(matches!(
            disposition(reply),
            CallDisposition::Interrupted {
                effect: EffectDisposition::NotDispatched,
                ..
            } | CallDisposition::Skipped { .. }
        ));
    }
}

struct RecordedGate {
    core: Arc<TestExecution>,
    records: Mutex<Vec<EffectEvidence>>,
}

impl EffectGate for RecordedGate {
    fn before_effect<'a>(
        &'a self,
        intent: &'a EffectIntent,
    ) -> ModelFuture<'a, Result<GateDecision, SafeFailure>> {
        self.core.before_effect(intent)
    }

    fn record<'a>(
        &'a self,
        intent: &'a EffectIntent,
        evidence: EffectEvidence,
    ) -> ModelFuture<'a, Result<(), SafeFailure>> {
        self.records.lock().unwrap().push(evidence.clone());
        self.core.record(intent, evidence)
    }

    fn reconcile<'a>(
        &'a self,
        caller: &'a RunIdentity,
        intent: &'a EffectIntent,
    ) -> ModelFuture<'a, Result<EffectEvidence, SafeFailure>> {
        self.core.reconcile(caller, intent)
    }
}

#[tokio::test]
async fn handler_errors_preserve_explicit_effect_evidence_at_each_boundary() {
    for effect in [
        EffectDisposition::NotDispatched,
        EffectDisposition::Terminal {
            outcome: TerminalEffectOutcome::Cancelled,
        },
        EffectDisposition::Terminal {
            outcome: TerminalEffectOutcome::Succeeded,
        },
    ] {
        let calls = Arc::new(AtomicUsize::new(0));
        let invoke = calls.clone();
        let tool = Tool::standalone(
            ToolDeclaration::new("work", json!({"type":"object"})),
            Ok::<Value, _>,
            None,
            move |_, _| {
                invoke.fetch_add(1, Ordering::SeqCst);
                let mut error = failure("handler_error");
                error.effect = Some(effect);
                Box::pin(async move { Err::<(), _>(error) })
            },
            |()| Ok(Vec::new()),
        );
        let agent = builder().tool(tool).build().unwrap();
        let execution = Arc::new(TestExecution::default());
        let gate = Arc::new(RecordedGate {
            core: execution.clone(),
            records: Mutex::new(Vec::new()),
        });
        let host = TestHost::new(model([argument_turn("work", &json!({})), text("done")]))
            .with_execution(execution.clone(), false);
        let result = agent
            .run(
                (),
                input(),
                host.bindings().0.with_effect_gate(gate.clone()),
                RunOverrides::default(),
            )
            .await
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let records = gate.records.lock().unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].disposition, effect);
        let ledger = execution
            .ordering(&result.history.scope.thread_id)
            .snapshot();
        assert_eq!(ledger.entries[0].operations[0].disposition, Some(effect));
        assert!(
            matches!(disposition(&reply_group(&result, 0)[0]), CallDisposition::Failed(error) if error.code == "handler_error" && error.effect == Some(effect))
        );
    }
}
