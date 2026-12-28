use super::*;
use owlagent_core::BytesValue;
use owlagent_harness::{
    capability::{Binding, Capability, CapabilityId, Hooks, Namespace, StateCodec},
    composition::{Correction, OutputIssue},
    run::BindContext,
};
use owlagent_storage::state::StateBlobStore;

struct Probe(CapabilityId, Arc<Hooks>);
impl Probe {
    fn new(hooks: Hooks) -> Self {
        Self(CapabilityId::new("probe"), Arc::new(hooks))
    }
}
struct Codec;
impl StateCodec for Codec {
    fn version(&self) -> u32 {
        1
    }
    fn validate(&self, namespace: &Namespace) -> Result<(), SafeFailure> {
        if namespace.payload == BytesValue::Inline("invalid".into()) {
            return Err(failure("state_rejected"));
        }
        Ok(())
    }
}
impl Capability for Probe {
    fn id(&self) -> &CapabilityId {
        &self.0
    }
    fn state_codec(&self) -> Option<Arc<dyn StateCodec>> {
        Some(Arc::new(Codec))
    }
    fn bind(self: Arc<Self>, _: BindContext<'_>) -> Result<Binding, SafeFailure> {
        Ok(Binding::default().with_hooks(self.1.clone()))
    }
}
fn namespace(value: &'static str) -> Namespace {
    Namespace {
        id: CapabilityId::new("probe"),
        version: 1,
        payload: BytesValue::Inline(value.into()),
        refs: vec![],
    }
}

#[tokio::test]
async fn failed_step_retains_state_and_invalid_unwind_cannot_replace_an_accepted_cut() {
    for invalid in [false, true] {
        let hooks = Hooks::new()
            .wrap_model(|call| {
                call.view.stage(namespace("before-request"));
                call.proceed()
            })
            .wrap_output(|_| Box::pin(async { Err(OutputIssue::Fatal(failure("rejected"))) }))
            .wrap_run(move |call| {
                Box::pin(async move {
                    let view = call.view;
                    let result = call.next.run(call.input).await;
                    if invalid {
                        view.stage(namespace("invalid"));
                    }
                    result
                })
            });
        let agent = builder().capability(Probe::new(hooks)).build().unwrap();
        let host = TestHost::new(model([text("reject")]));
        let result = agent
            .run(input())
            .host(host.checkpoint_bindings().0)
            .await
            .unwrap();
        assert!(
            matches!(result.outcome.disposition(), RunDisposition::Failed(error) if error.code == "rejected")
        );
        let cut = result.checkpoint.latest_candidate().unwrap();
        let expected = namespace("before-request");
        let BytesValue::Ref(blob) = &cut.state().capabilities.get(&expected.id).unwrap().payload
        else {
            panic!("the persisted namespace must be externalized");
        };
        let bytes = host.checkpoints().blobs().load(blob).await.unwrap();
        assert_eq!(bytes.as_ref(), b"before-request");
        assert_eq!(
            result
                .outcome
                .cleanup_issues()
                .iter()
                .any(|i| i.failure.code == "state_rejected" && i.owner == expected.id),
            invalid
        );
    }
}

fn native_document(value: PartValue) -> Vec<Step> {
    vec![
        Step::Emit(ProviderEvent::PartStart {
            id: 0,
            kind: PartKind::Structured {
                role: "output".into(),
            },
        }),
        Step::Emit(ProviderEvent::PartEnd {
            id: 0,
            value: Some(value),
        }),
        finish(FinishReason::Stop),
    ]
}

#[tokio::test]
async fn output_wrappers_repair_prompted_fences_and_malformed_native_json_before_parsing() {
    use owlagent_harness::composition::JsonProjection;
    for native in [false, true] {
        let (projection, turn) = if native {
            (
                JsonProjection::NativeSchema,
                native_document(PartValue::InvalidOutputJson(r#"{"answer":"fixed""#.into())),
            )
        } else {
            (
                JsonProjection::Prompted,
                text("```json\n{\"answer\":\"fixed\"}\n```"),
            )
        };
        let hooks = Hooks::new().wrap_output(move |mut call| {
            assert_eq!(call.input.invalid_structured_output, native);
            let Some(OutputCandidate::Text(raw)) = &mut call.input.candidate else {
                panic!("expected raw JSON")
            };
            if native {
                raw.push('}');
                call.input.invalid_structured_output = false;
            } else {
                *raw = raw
                    .strip_prefix("```json\n")
                    .unwrap()
                    .strip_suffix("\n```")
                    .unwrap()
                    .to_owned();
            }
            call.proceed()
        });
        let contract = OutputContract::new(
            OutputSchema::Json(json!({"type":"object"})),
            |candidate| {
                let OutputCandidate::Json(value) = candidate else {
                    panic!("expected parsed document")
                };
                Ok(value["answer"].as_str().unwrap().to_string())
            },
            |_| Ok(()),
            |_| None,
        )
        .json_projection(projection);
        let agent = builder()
            .max_output_retries(0)
            .capability(Probe::new(hooks))
            .output(contract)
            .build()
            .unwrap();
        let result = run(&agent, &TestHost::new(model([turn]))).await;
        assert_eq!(result.output.as_deref(), Some("fixed"));
        assert_eq!(result.usage.requests, 1);
    }
}

#[tokio::test]
async fn schema_output_defaults_to_two_safe_corrections_and_honors_zero() {
    #[derive(serde::Deserialize, schemars::JsonSchema)]
    struct Answer {
        count: u32,
    }
    for disable in [false, true] {
        let bad = || native_document(PartValue::Json(json!({"count":"private-candidate"})));
        let provider = model([
            bad(),
            bad(),
            native_document(PartValue::Json(json!({"count":42}))),
        ]);
        let agent = if disable {
            builder().max_output_retries(0)
        } else {
            builder()
        };
        let agent = agent.output_json::<Answer>().build().unwrap();
        let host = TestHost::new(provider.clone());
        let result = Box::pin(agent.run(input()).host(host.bindings().0))
            .await
            .unwrap();
        if disable {
            assert!(
                matches!(result.outcome.disposition(), RunDisposition::Failed(e) if e.code == "output_validation_failed")
            );
            assert_eq!(provider.received().len(), 1);
        } else {
            assert_eq!(result.output.unwrap().count, 42);
            let requests = provider.received();
            assert_eq!(requests.len(), 3);
            for (request, _) in &requests[1..] {
                let Some(Message::Request(last)) = request.history().messages.last() else {
                    panic!("retry")
                };
                let RequestPart::RetryPrompt { content, .. } = &last.parts[0] else {
                    panic!("correction")
                };
                let [Content::Text(hint)] = &content[..] else {
                    panic!("text hint")
                };
                assert!(
                    hint.contains("/properties/count/type") && hint.contains("type constraint"),
                    "{hint}"
                );
                assert!(!hint.contains("private-candidate"));
            }
        }
    }
}

#[tokio::test]
async fn output_transform_and_post_validation_correction_share_the_retry_budget() {
    for tool in [false, true] {
        let hooks = Hooks::new().wrap_output(|mut call| {
            Box::pin(async move {
                let retry = match call.input.candidate.as_mut().unwrap() {
                    OutputCandidate::Text(text) => {
                        let retry = text == "retry";
                        *text = "transformed".into();
                        retry
                    }
                    OutputCandidate::Tool { name, arguments } => {
                        assert_eq!(name, "answer");
                        let retry = arguments["answer"] == "retry";
                        arguments["answer"] = json!("transformed");
                        retry
                    }
                    OutputCandidate::Json(_) => unreachable!(),
                };
                let completion = call.proceed().await?;
                assert!(completion.succeeded());
                if retry {
                    return Err(OutputIssue::Correct(Correction::model_safe(
                        "Use the new value.",
                    )));
                }
                Ok(completion)
            })
        });
        let agent = builder()
            .capability(Probe::new(hooks))
            .max_output_retries(1);
        let (agent, provider) = if tool {
            (
                agent.output(output_contract()),
                model([output_turn("retry"), output_turn("ok")]),
            )
        } else {
            (agent.output_text(), model([text("retry"), text("ok")]))
        };
        let result = run(&agent.build().unwrap(), &TestHost::new(provider.clone())).await;
        assert_eq!(result.output.as_deref(), Some("transformed"));
        let requests = provider.received();
        assert_eq!(requests.len(), 2);
        assert!(format!("{:?}", requests[1].0.history()).contains("Use the new value."));
    }
}

#[tokio::test]
async fn post_validate_stops_dispatch_but_post_execute_preserves_the_receipt() {
    for execute in [false, true] {
        let hooks = if execute {
            Hooks::new().wrap_execute(|call| {
                Box::pin(async move {
                    assert_eq!(call.input.key(), &call.input.occurrence().call);
                    assert_eq!(call.proceed().await?.admitted(), Some(true));
                    Err(failure("late_rejection"))
                })
            })
        } else {
            Hooks::new().wrap_validate(|call| {
                Box::pin(async move {
                    call.proceed().await?;
                    Err(failure("validation_rejected"))
                })
            })
        };
        let calls = Arc::new(AtomicUsize::new(0));
        let agent = builder()
            .capability(Probe::new(hooks))
            .tool(counting_tool(
                ToolDeclaration::new("invoke", json!({"type":"object"})),
                &calls,
                true,
            ))
            .build()
            .unwrap();
        let host = TestHost::new(model([argument_turn("invoke", &json!({})), text("done")]))
            .with_execution(Arc::new(TestExecution::default()), false);
        let result = run(&agent, &host).await;
        assert_eq!(calls.load(Ordering::SeqCst), usize::from(execute));
        if execute {
            assert!(
                result
                    .outcome
                    .cleanup_issues()
                    .iter()
                    .any(|i| i.owner.as_str() == "probe" && i.failure.code == "late_rejection")
            );
            assert_eq!(
                disposition(&reply_group(&result, 0)[0]),
                &CallDisposition::Returned
            );
        } else {
            assert!(
                matches!(result.outcome.disposition(), RunDisposition::Failed(error) if error.code == "validation_rejected")
            );
        }
    }
}

use owlagent_harness::{
    capability::{
        BoundCapability, DriverAction, HistoryPatch, HookFuture, PrefixFold, RunFact, RunView,
    },
    run::{EgressPolicy, EmbeddedHost},
    tools::{Inventory, ToolsetLayer},
};

struct Monitor {
    owner: CapabilityId,
    events: Arc<std::sync::Mutex<Vec<RunFact>>>,
    fold: Option<usize>,
    layers: Vec<Arc<dyn ToolsetLayer>>,
}
impl Capability for Monitor {
    fn id(&self) -> &CapabilityId {
        &self.owner
    }
    fn bind(self: Arc<Self>, _: BindContext<'_>) -> Result<Binding, SafeFailure> {
        Ok(Binding::default().with_hooks(self))
    }
}
impl BoundCapability for Monitor {
    fn tool_layers(&self) -> &[Arc<dyn ToolsetLayer>] {
        &self.layers
    }
    fn observe<'a>(&'a self, view: RunView<'a>, fact: &'a RunFact) -> HookFuture<'a, ()> {
        assert_ne!(view.history().messages.len(), 0);
        assert_eq!(
            view.summary().input_source.as_ref(),
            Some(&input().key.source)
        );
        if let RunFact::StepFinished(step) = fact {
            assert_eq!(view.summary().step, step.ordinal);
            if step.ordinal == 1 && self.fold.is_none() {
                view.propose(DriverAction::RequestCompaction);
                view.propose(DriverAction::Nudge(
                    "avoid repeating this invocation".into(),
                ));
            }
        }
        self.events.lock().unwrap().push(fact.clone());
        Box::pin(async { Ok(()) })
    }
    fn process_history<'a>(&'a self, view: RunView<'a>) -> HookFuture<'a, Option<HistoryPatch>> {
        let patch = self
            .fold
            .filter(|_| view.summary().step == 2)
            .map(|message_count| HistoryPatch {
                fold: Some(PrefixFold {
                    message_count,
                    summary: "settled work".into(),
                }),
                ..HistoryPatch::default()
            });
        Box::pin(async move { Ok(patch) })
    }
}
fn monitored(
    fold: Option<usize>,
    events: Arc<std::sync::Mutex<Vec<RunFact>>>,
) -> Agent<(), String> {
    builder()
        .capability(Monitor {
            owner: CapabilityId::new("monitor"),
            events,
            fold,
            layers: vec![],
        })
        .tool(counting_tool(
            ToolDeclaration::new("invoke", json!({"type":"object"})),
            &Arc::default(),
            true,
        ))
        .build()
        .unwrap()
}
fn repetitions() -> Arc<ScriptedModel> {
    model([
        argument_turn("invoke", &json!({"n":1})),
        argument_turn("invoke", &json!({"n":1})),
        text("done"),
    ])
}
#[tokio::test]
async fn embedded_actions_consume_loop_facts_without_a_sink_and_can_be_disabled() {
    for enabled in [true, false] {
        let events = Arc::default();
        let agent = monitored(None, Arc::clone(&events));
        let script = repetitions();
        let mut host = EmbeddedHost::new(owlagent_model::ModelBinding::new(
            script.clone(),
            EgressPolicy::LocalOnly,
        ))
        .allow_local(CapabilityId::new("owlagent.agent"), "invoke");
        if !enabled {
            host = host.with_driver_actions(false);
        }
        let result = agent.run(input()).embedded(host).await.unwrap();
        assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
        let requests = script.received();
        assert_eq!(requests.len(), 3);
        let wire = serde_json::to_string(requests[2].0.history()).unwrap();
        assert_eq!(wire.contains("avoid repeating this invocation"), enabled);
        assert_eq!(wire.contains("owlagent.compaction.input_sources"), enabled);
        assert!(
            !serde_json::to_string(requests[1].0.history())
                .unwrap()
                .contains("avoid repeating")
        );
        let events = events.lock().unwrap();
        let calls = events
            .iter()
            .filter_map(|event| match event {
                RunFact::ToolCall {
                    call,
                    name,
                    arguments_digest,
                } => Some((call, name, arguments_digest)),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(calls.len(), 2);
        assert_ne!(calls[0].0, calls[1].0);
        assert_eq!(calls[0].1, "invoke");
        assert_eq!(calls[0].2, calls[1].2);
        for (key, _, _) in calls {
            assert!(events.iter().any(|event|matches!(event,RunFact::ExecutionSettled {occurrence, target, disposition: Some(CallDisposition::Returned), ..} if &occurrence.call == key && target == "tool/native/invoke")));
            assert!(events.iter().any(|event|matches!(event,RunFact::ToolResult{call,disposition:Some(CallDisposition::Returned),..} if call==key)));
        }
    }
}
#[tokio::test]
async fn prefix_folds_preserve_retirement_and_reject_cuts_through_a_batch() {
    for count in [3, 2] {
        let agent = monitored(Some(count), Arc::default());
        let host =
            TestHost::new(repetitions()).with_execution(Arc::new(TestExecution::default()), false);
        let result = agent
            .run(input())
            .host(host.checkpoint_bindings().0)
            .await
            .unwrap();
        let cut = result.checkpoint.latest_candidate().unwrap();
        let history = serde_json::to_string(&cut.state().history).unwrap();
        if count == 3 {
            assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
            assert!(history.contains("settled work"));
            assert_eq!(cut.state().retired.len(), 1);
            assert_eq!(cut.state().context.as_ref().unwrap().receipts.len(), 1);
        } else {
            assert!(
                matches!(result.outcome.disposition(),RunDisposition::Failed(f) if f.code=="invalid_history_patch")
            );
            assert!(!history.contains("settled work"));
            assert_eq!(cut.state().retired.len(), 0);
        }
    }
}

struct Presentation;
impl ToolsetLayer for Presentation {
    fn apply<'a>(&'a self, view: RunView<'a>, inventory: &'a mut Inventory) -> HookFuture<'a, ()> {
        Box::pin(async move {
            assert_eq!(view.history().messages.len(), 1);
            let handle = inventory.iter().next().unwrap().0;
            inventory.set_group(
                handle,
                Some(ToolGroup {
                    name: "files_".into(),
                    description: "filesystem".into(),
                }),
            )?;
            inventory.set_defer_loading(handle, true)?;
            let tool = inventory.iter().next().unwrap().2;
            assert!(tool.defer_loading);
            assert_eq!(tool.presentation.group.as_ref().unwrap().name, "files_");
            inventory.restrict_visibility(handle)?;
            assert!(inventory.set_group(handle, None).is_err());
            assert!(inventory.set_defer_loading(handle, false).is_err());
            Ok(())
        })
    }
}
#[tokio::test]
async fn tool_layers_cannot_reveal_a_removed_registration() {
    let agent = builder()
        .capability(Monitor {
            owner: CapabilityId::new("presentation"),
            events: Arc::default(),
            fold: None,
            layers: vec![Arc::new(Presentation)],
        })
        .tool(counting_tool(
            ToolDeclaration::new("hidden", json!({"type":"object"})),
            &Arc::default(),
            true,
        ))
        .build()
        .unwrap();
    let script = model([text("done")]);
    let host =
        TestHost::new(script.clone()).with_execution(Arc::new(TestExecution::default()), false);
    assert_eq!(run(&agent, &host).await.into_output().unwrap(), "done");
    assert_eq!(script.received()[0].0.tools(), []);
}

#[tokio::test]
async fn cancelled_validation_commits_the_last_staged_namespace() {
    let host = TestHost::new(model([text("cancelled")]));
    let (bindings, cancellation) = host.checkpoint_bindings();
    let hooks = Hooks::new().wrap_output(move |call| {
        call.view.stage(namespace("cancelled-cut"));
        cancellation.cancel();
        Box::pin(std::future::pending())
    });
    let agent = builder().capability(Probe::new(hooks)).build().unwrap();
    let result = agent.run(input()).host(bindings).await.unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Cancelled);
    let cut = result.checkpoint.latest_candidate().unwrap();
    let BytesValue::Ref(blob) = &cut
        .state()
        .capabilities
        .get(&CapabilityId::new("probe"))
        .unwrap()
        .payload
    else {
        panic!("expected saved cancellation state")
    };
    assert_eq!(
        host.checkpoints()
            .blobs()
            .load(blob)
            .await
            .unwrap()
            .as_ref(),
        b"cancelled-cut"
    );
}

#[tokio::test]
async fn projection_can_omit_only_a_settled_prefix_without_changing_the_cut() {
    for count in [3, 2] {
        let script = repetitions();
        let host =
            TestHost::new(script.clone()).with_execution(Arc::new(TestExecution::default()), false);
        let hooks = Hooks::new().wrap_model(move |mut call| {
            if call.view.summary().step == 2 {
                call.input.messages.omit_prefix = count;
            }
            call.proceed()
        });
        let agent = builder()
            .capability(Probe::new(hooks))
            .tool(counting_tool(
                ToolDeclaration::new("invoke", json!({"type":"object"})),
                &Arc::default(),
                true,
            ))
            .build()
            .unwrap();
        let result = agent
            .run(input())
            .host(host.checkpoint_bindings().0)
            .await
            .unwrap();
        let cut = result.checkpoint.latest_candidate().unwrap();
        assert!(
            serde_json::to_string(&cut.state().history)
                .unwrap()
                .contains("primary-only-task")
        );
        if count == 3 {
            assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
            assert_eq!(script.received()[2].0.history().messages.len(), 2);
        } else {
            assert!(
                matches!(result.outcome.disposition(),RunDisposition::Failed(f) if f.code=="invalid_request_projection")
            );
            assert_eq!(script.received().len(), 2);
        }
    }
}
