mod schema;

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use futures_util::StreamExt;
use owlagent_core::{
    CallDisposition, Content, ErrorKind, InputId, InputKey, InputSource, SafeFailure,
};
use owlagent_harness::{
    Agent, AgentBuilder, HarnessRunEvent, RunInput,
    browser::{
        BrowserBinding, BrowserCatalog, BrowserRuntime, BrowserScope, BrowserTool, TabAccess,
        WebSocketSource,
    },
    capability::browser::BrowserUseCapability,
    checkpoint::{CheckpointCandidate, RestoreRequest},
    composition::{ModelCostPolicy, OutputCandidate, OutputContract, OutputSchema},
    run::{
        HarnessObservation, HostConfiguration, RunBindings, RunDisposition, RunOverrides, RunUse,
    },
    testing::{TestExecution, TestHost},
    tools::{
        ApprovalDecision, DeferredFeedback, DeferredToolEntry, DeferredToolResume, PermissionMode,
        Tool, ToolDeclaration,
    },
};
use owlagent_model::{
    FinishReason, PartDelta, PartKind, PartValue, ProviderEvent, SuspensionRequirements, ToolKind,
    ToolSchemaSpec,
    testing::{ScriptedModel, Step},
};
use owlagent_stream_protocol::{
    AguiEventProcessor, HarnessAguiObserver,
    consumer::StreamConsumer,
    display::{
        DisplayFold, DisplayIdentity, FrameCorrelation, FramePosition, ItemStatus, ItemValue,
    },
    wire::{Event, MessageContent},
};
use serde_json::{Value, json};

fn input() -> RunInput {
    RunInput {
        key: InputKey {
            source: InputSource::new("test"),
            input_id: InputId::new("input"),
        },
        content: vec![Content::Text("fixture".into())],
    }
}

fn observer(bindings: &RunBindings<'_>) -> HarnessAguiObserver {
    let identity = bindings.identity();
    HarnessAguiObserver::new(identity.history.thread_id.clone(), identity.run_id.clone())
}

fn call_parts(id: u32, name: &str, output: bool, arguments: &Value) -> [Step; 2] {
    let provider_call_id = Some("reused-provider-label".into());
    let kind = if output {
        PartKind::OutputCall {
            name: name.into(),
            provider_call_id,
        }
    } else {
        PartKind::FunctionCall {
            name: name.into(),
            provider_call_id,
        }
    };
    [
        Step::Emit(ProviderEvent::PartStart { id, kind }),
        Step::Emit(ProviderEvent::PartEnd {
            id,
            value: Some(PartValue::Arguments(arguments.to_string())),
        }),
    ]
}

fn finish(reason: FinishReason) -> Step {
    Step::Emit(ProviderEvent::Finished {
        reason,
        safe_detail: None,
    })
}

fn fold(consumer: &mut StreamConsumer, events: impl IntoIterator<Item = Event>) {
    for event in events {
        consumer
            .observe(serde_json::to_value(&event).unwrap(), |_| Ok(()))
            .unwrap_or_else(|err| panic!("{event:?}: {err}"));
    }
}

#[tokio::test]
async fn reviewer_arguments_never_escape_in_public_calls() {
    const BROWSER_SECRET: &str = "private-browser-password-sentinel";
    const TOOL_SECRET: &str = "private-denied-argument-sentinel";
    let private = Tool::standalone(
        ToolDeclaration::new("private", json!({"type":"object"})),
        Ok::<Value, SafeFailure>,
        None,
        |_: Value, _| Box::pin(async { panic!("denied tool must not execute") }),
        |()| Ok(Vec::new()),
    )
    .review_arguments(Value::clone);
    let agent = AgentBuilder::new("private-tools")
        .tool(private)
        .capability_arc(Arc::new(BrowserUseCapability::new([BrowserTool::Act])))
        .cost_policy(ModelCostPolicy::Disabled)
        .build()
        .unwrap();
    let mut first = Vec::from(call_parts(
        0,
        "browser_act",
        false,
        &json!({"action":{"kind":"fill","target":{"kind":"ref","ref":"e1"},"text":BROWSER_SECRET}}),
    ));
    first.extend(call_parts(
        1,
        "private",
        false,
        &json!({"secret":TOOL_SECRET}),
    ));
    first.push(finish(FinishReason::ToolRequest));
    let second = vec![
        Step::Emit(ProviderEvent::PartStart {
            id: 0,
            kind: PartKind::Text,
        }),
        Step::Emit(ProviderEvent::PartEnd {
            id: 0,
            value: Some(PartValue::Text("done".into())),
        }),
        finish(FinishReason::Stop),
    ];
    let host = TestHost::new(Arc::new(ScriptedModel::from_steps([first, second])))
        .with_execution(Arc::new(TestExecution::default()), false);
    let scope = BrowserScope::new(
        BrowserRuntime::new(Arc::new(WebSocketSource::new("ws://127.0.0.1:1"))),
        TabAccess::Owned,
        vec!["owned-tab".into()],
    );
    let bindings = TestHost::authorize_bindings(
        host.bindings().0,
        Arc::new(|_, usage| !matches!(usage, RunUse::Effect { .. })),
    )
    .with_browsers(BrowserCatalog::new(vec![BrowserBinding::new("fixture", scope)], None).unwrap());
    let mut observer = observer(&bindings);
    let mut stream = agent.run(input()).host(bindings).stream();
    let mut calls = Vec::new();
    let mut denials = 0;
    let mut wire = Vec::new();
    while let Some(item) = stream.next().await {
        if let HarnessRunEvent::Observation { observation, .. } = &item {
            let public = format!("{observation:?}");
            assert!(!public.contains(BROWSER_SECRET) && !public.contains(TOOL_SECRET));
            match observation {
                HarnessObservation::CallsAccepted {
                    calls: accepted, ..
                } => {
                    assert!(accepted.iter().all(|call| call.arguments.is_none()));
                    calls.extend(accepted.iter().map(|call| call.name.clone()));
                }
                HarnessObservation::CallReplied(reply)
                    if matches!(reply.disposition, Some(CallDisposition::Denied { .. })) =>
                {
                    denials += 1;
                }
                _ => (),
            }
        }
        wire.extend(observer.observe(&item).unwrap().durable);
    }
    observer.finish().unwrap();
    assert_eq!(calls, ["browser_act", "private"]);
    assert_eq!(denials, 2);
    let serialized = serde_json::to_string(&wire).unwrap();
    assert!(!serialized.contains(BROWSER_SECRET) && !serialized.contains(TOOL_SECRET));
    assert_eq!(
        wire.iter()
            .filter(|event| matches!(event, Event::ToolCallArgs { delta, .. } if delta.is_empty()))
            .count(),
        2
    );
    fold(&mut StreamConsumer::default(), wire);
}

struct RedactOutcomes;

impl AguiEventProcessor for RedactOutcomes {
    fn result_content(
        &self,
        event: &Event,
        content: &MessageContent,
    ) -> Result<MessageContent, String> {
        if event
            .base()
            .metadata
            .as_ref()
            .is_some_and(|metadata| metadata.contains_key("owlagent.tool_outcome"))
        {
            Ok(MessageContent::Text("redacted".into()))
        } else {
            Ok(content.clone())
        }
    }
}

#[tokio::test]
async fn denied_and_skipped_siblings_project_one_classified_result_each() {
    fn unused(name: &str, configure: impl FnOnce(&mut ToolDeclaration)) -> Tool<()> {
        let mut declaration = ToolDeclaration::new(name, json!({"type":"object"}));
        configure(&mut declaration);
        Tool::standalone(
            declaration,
            |value: Value| {
                if value.get("invalid").is_some() {
                    Err(SafeFailure::new(
                        ErrorKind::ToolOrExecution,
                        "invalid_arguments",
                        "invalid test arguments",
                    ))
                } else {
                    Ok(value)
                }
            },
            None,
            |_: Value, _| Box::pin(async { panic!("a not-dispatched call ran") }),
            |()| Ok(Vec::new()),
        )
    }
    let agent = AgentBuilder::new("classified-results")
        .cost_policy(ModelCostPolicy::Disabled)
        .tool(unused("denied", |tool| {
            tool.permission = PermissionMode::Deny;
        }))
        .tool(unused("invalid", |tool| tool.retry_limit = 0))
        .tool(unused("skipped", |_| {}))
        .build()
        .unwrap();
    let mut steps = Vec::from(call_parts(0, "denied", false, &json!({})));
    steps.extend(call_parts(1, "invalid", false, &json!({"invalid":true})));
    steps.extend(call_parts(2, "skipped", false, &json!({})));
    steps.push(finish(FinishReason::ToolRequest));
    let host = TestHost::new(Arc::new(ScriptedModel::from_steps([steps])))
        .with_execution(Arc::new(TestExecution::default()), false);
    let (bindings, _) = host.bindings();
    let identity = bindings.identity();
    let mut display = DisplayFold::new(DisplayIdentity {
        thread: identity.history.thread_id.clone(),
        run: identity.run_id.clone(),
        producer_incarnation: "test".into(),
        audience: "test".into(),
        processor_version: "1".into(),
        retention_version: "1".into(),
    });
    let mut observer = observer(&bindings).with_processor(RedactOutcomes);
    let mut stream = agent.run(input()).host(bindings).stream();
    let mut consumer = StreamConsumer::default();
    let mut position = 0;
    let mut outcomes = Vec::new();
    while let Some(item) = stream.next().await {
        for frame in observer.observe(&item).unwrap().durable {
            let wire = schema::assert_event(&frame);
            if let Some(outcome) = wire["metadata"]["owlagent.tool_outcome"].as_str() {
                assert_eq!(wire["type"], "TOOL_CALL_RESULT");
                assert!(wire["metadata"].get("owlagent.system_failure").is_none());
                assert_eq!(wire["content"], "redacted");
                outcomes.push(outcome.to_owned());
            }
            consumer.observe(wire, |_| Ok(())).unwrap();
            position += 1;
            display
                .apply(
                    FramePosition::Durable(position),
                    frame,
                    &FrameCorrelation::default(),
                )
                .unwrap();
        }
    }
    observer.finish().unwrap();
    consumer.finish().unwrap();
    assert_eq!(outcomes, ["denied", "skipped"]);
    for (name, status) in [
        ("denied", ItemStatus::Failed),
        ("skipped", ItemStatus::Completed),
    ] {
        let item = display
            .items()
            .iter()
            .find(|item| item.shape.name.as_deref() == Some(name))
            .unwrap();
        assert_eq!(item.status, status);
        assert_eq!(item.data["result"], ItemValue::Inline("redacted".into()));
        assert_eq!(item.data["result_outcome"], ItemValue::Inline(name.into()));
        assert!(!item.data.contains_key("metadata.owlagent.system_failure"));
    }
}

fn approval_agent(count: Arc<AtomicUsize>) -> Agent<(), String> {
    let mut declaration = ToolDeclaration::new("write", json!({"type":"object"}));
    declaration.permission = PermissionMode::Ask;
    declaration.version = "fixture".into();
    let tool = Tool::standalone(
        declaration,
        Ok::<Value, SafeFailure>,
        None,
        move |_: Value, _| {
            count.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        },
        |()| Ok(vec![Content::Text("approved write".into())]),
    );
    let output = OutputContract::new(
        OutputSchema::Tools {
            declarations: vec![ToolSchemaSpec {
                name: "answer".into(),
                schema: json!({"type":"object","properties":{"answer":{"type":"string"}},"required":["answer"]}),
                kind: ToolKind::Function,
            }],
            forced_choice: None,
        },
        |candidate| match candidate {
            OutputCandidate::Tool { arguments, .. } => {
                Ok(arguments["answer"].as_str().unwrap().to_owned())
            }
            _ => Err(SafeFailure::new(
                ErrorKind::OutputOrLimit,
                "unexpected_output",
                "Expected a tool output",
            )),
        },
        |_| Ok(()),
        |_| None,
    );
    AgentBuilder::new("approval")
        .cost_policy(ModelCostPolicy::Disabled)
        .tool(tool)
        .output(output)
        .build()
        .unwrap()
}

fn approved_request(cut: Arc<CheckpointCandidate>) -> RestoreRequest {
    let deferred = cut.state().deferred.as_ref().unwrap();
    RestoreRequest {
        deferred: Some(DeferredToolResume {
            scope: deferred.scope.clone(),
            response_id: deferred.response_id.clone(),
            batch_id: deferred.batch_id.clone(),
            entries: deferred
                .targets
                .iter()
                .map(|target| DeferredToolEntry {
                    request_id: target.request.request_id.clone(),
                    occurrence: target.request.occurrence.clone(),
                    feedback: DeferredFeedback::Approval(ApprovalDecision::Approve {
                        authorized_override: None,
                        decision_ref: "fixture-approval".into(),
                    }),
                })
                .collect(),
        }),
        ..RestoreRequest::new(cut)
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "exercise both sides of one restored publication"
)]
async fn restored_approval_replies_under_original_id_and_publishes_delayed_output() {
    let executions = Arc::new(AtomicUsize::new(0));
    let agent = approval_agent(executions.clone());
    let mut turn = Vec::from(call_parts(0, "write", false, &json!({})));
    turn.extend(call_parts(1, "answer", true, &json!({"answer":"original"})));
    turn.push(finish(FinishReason::ToolRequest));
    let model = Arc::new(ScriptedModel::from_steps([turn]));
    let host =
        TestHost::new(model.clone()).with_execution(Arc::new(TestExecution::default()), false);
    let configuration = HostConfiguration {
        deferred_tools_supported: true,
        ..HostConfiguration::default()
    };
    let overrides = RunOverrides {
        deferred_tools: Some(true),
        ..RunOverrides::default()
    };
    let bindings = host
        .checkpoint_bindings()
        .0
        .replace_host_configuration(configuration.clone());
    let mut first = observer(&bindings);
    let mut associations = Vec::new();
    let mut cut = None;
    let mut consumer = StreamConsumer::default();
    let mut stream = agent
        .run(input())
        .overrides(overrides.clone())
        .host(bindings)
        .stream();
    while let Some(item) = stream.next().await {
        let batch = first.observe(&item).unwrap();
        fold(&mut consumer, batch.durable);
        associations.extend(batch.associations);
        if let HarnessRunEvent::Result(event) = item {
            assert_eq!(
                event.result.outcome.disposition(),
                &RunDisposition::Suspended
            );
            cut = event.result.checkpoint.latest_candidate();
        }
    }
    first.finish().unwrap();
    assert_eq!(executions.load(Ordering::SeqCst), 0);
    assert_eq!(
        associations.len(),
        1,
        "unfinished output must not be announced"
    );
    let original = associations[0].clone();
    let cut = cut.unwrap();
    let bindings = host
        .successor_bindings(&cut)
        .unwrap()
        .0
        .replace_host_configuration(configuration);
    let mut resumed = observer(&bindings).with_prior_calls(associations).unwrap();
    let mut stream = agent
        .resume(approved_request(cut))
        .overrides(overrides)
        .host(bindings)
        .stream();
    let mut successors = Vec::new();
    let mut wire = Vec::new();
    while let Some(item) = stream.next().await {
        let projected = resumed.observe(&item).unwrap();
        wire.extend(projected.durable);
        successors.extend(projected.associations);
        match item {
            HarnessRunEvent::Observation {
                observation: HarnessObservation::ModelRequest { .. },
                ..
            } => panic!("settlement dispatched a model"),
            HarnessRunEvent::Result(event) => {
                assert_eq!(event.result.output.as_deref(), Some("original"));
            }
            HarnessRunEvent::Observation { .. } => (),
        }
    }
    resumed.finish().unwrap();
    assert_eq!(executions.load(Ordering::SeqCst), 1);
    assert_eq!(model.received().len(), 1);
    assert_eq!(
        resumed.source_call(&original.tool_call_id),
        Some(&original.source)
    );
    assert_eq!(successors.len(), 1);
    assert_eq!(successors[0].source.run, original.source.run);
    let results: Vec<_> = wire
        .iter()
        .filter_map(|event| match event {
            Event::ToolCallResult { tool_call_id, .. } => Some(tool_call_id),
            _ => None,
        })
        .collect();
    assert_eq!(
        results,
        [&original.tool_call_id, &successors[0].tool_call_id]
    );
    let starts: Vec<_> = wire
        .iter()
        .filter_map(|event| match event {
            Event::ToolCallStart { tool_call_id, .. } => Some(tool_call_id),
            _ => None,
        })
        .collect();
    assert_eq!(starts, [&successors[0].tool_call_id]);
    fold(&mut consumer, wire);
    consumer.finish().unwrap();
}

#[tokio::test]
async fn restored_provider_part_can_end_as_its_first_frame() {
    let model = Arc::new(ScriptedModel::from_steps([
        vec![
            Step::Emit(ProviderEvent::PartStart {
                id: 0,
                kind: PartKind::Text,
            }),
            Step::Emit(ProviderEvent::PartDelta {
                id: 0,
                delta: PartDelta::Text("existing prefix".into()),
            }),
            Step::Emit(ProviderEvent::Suspended(SuspensionRequirements {
                predecessor: "provider-prior".into(),
                continuation: "private-token".into(),
            })),
        ],
        vec![
            Step::Emit(ProviderEvent::PartEnd { id: 0, value: None }),
            finish(FinishReason::Stop),
        ],
    ]));
    let host = TestHost::new(model.clone());
    let agent = AgentBuilder::new("continuation")
        .cost_policy(ModelCostPolicy::Disabled)
        .build()
        .unwrap();
    let first = agent
        .run(input())
        .host(host.checkpoint_bindings().0)
        .await
        .unwrap();
    assert_eq!(first.outcome.disposition(), &RunDisposition::Suspended);
    let cut = first.checkpoint.latest_candidate().unwrap();
    let bindings = host.successor_bindings(&cut).unwrap().0;
    let mut observer = observer(&bindings);
    let mut stream = agent
        .resume(RestoreRequest {
            resume_usage: true,
            ..RestoreRequest::new(cut)
        })
        .host(bindings)
        .stream();
    let mut completed = false;
    while let Some(item) = stream.next().await {
        let batch = observer.observe(&item).unwrap();
        assert!(!batch.durable.iter().any(|event| matches!(
            event,
            Event::TextMessageStart { .. } | Event::TextMessageEnd { .. }
        )));
        if let HarnessRunEvent::Result(event) = item {
            assert_eq!(event.result.output.as_deref(), Some("existing prefix"));
            completed = true;
        }
    }
    assert!(completed);
    observer.finish().unwrap();
    assert_eq!(model.received().len(), 2);
}
