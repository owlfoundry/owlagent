use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use futures_util::StreamExt;
use owlagent_core::{
    Content, InputId, InputKey, InputSource, ModelAttemptId, RequestUsage, ResponseId, SafeFailure,
    Usage, UsageUpdate, UsageUpdateMode,
};
use owlagent_harness::{
    HarnessBuilder, HarnessRunEvent, RunInput,
    checkpoint::CheckpointCompatibility,
    composition::ModelCostPolicy,
    run::{
        EgressPolicy, EventHeader, HarnessObservation, ModelBinding, ModelPartKey, PublicPartKind,
        RunBindings, RunOverrides,
    },
    subagents::{ChildEdge, InlineHost, InlineInvocation, ParentCall},
    testing::{TestExecution, TestHost, TestReporting},
    tools::{ThreadOrdering, Tool, ToolDeclaration},
};
use owlagent_model::{
    CancellationToken, FinishReason, ModelFuture, PartKind, PartValue, ProviderEvent,
    testing::{ScriptedModel, Step},
};
use owlagent_stream_protocol::{
    AguiEventProcessor, HarnessAguiStreamObserver, processor::Entity, wire::Event,
};
use serde_json::{Value, json};

fn step(event: ProviderEvent) -> Step {
    Step::Emit(event)
}

fn call(name: &str, args: &Value) -> Vec<Step> {
    vec![
        step(ProviderEvent::PartStart {
            id: 0,
            kind: PartKind::FunctionCall {
                name: name.into(),
                provider_call_id: Some("same-native-label".into()),
            },
        }),
        step(ProviderEvent::PartEnd {
            id: 0,
            value: Some(PartValue::Arguments(args.to_string())),
        }),
        step(ProviderEvent::Finished {
            reason: FinishReason::ToolRequest,
            safe_detail: None,
        }),
    ]
}

fn text(value: &str, counts: &[u64]) -> Vec<Step> {
    let mut turn = vec![
        step(ProviderEvent::PartStart {
            id: 0,
            kind: PartKind::Text,
        }),
        step(ProviderEvent::PartEnd {
            id: 0,
            value: Some(PartValue::Text(value.into())),
        }),
    ];
    turn.extend(counts.iter().enumerate().map(|(index, count)| {
        step(ProviderEvent::Usage(UsageUpdate {
            position: u64::try_from(index).unwrap() + 1,
            mode: UsageUpdateMode::Cumulative,
            usage: RequestUsage {
                counts: Usage {
                    input_tokens: Some(*count),
                    ..Usage::default()
                },
                issues: Vec::new(),
            },
        }))
    }));
    turn.push(step(ProviderEvent::Finished {
        reason: FinishReason::Stop,
        safe_detail: None,
    }));
    turn
}

struct Inline(Arc<ScriptedModel>);

impl InlineHost for Inline {
    fn principal(&self, _: &ParentCall, _: &ChildEdge) -> Result<String, SafeFailure> {
        Ok("child-principal".into())
    }
    fn claim(&self, _: &InlineInvocation) -> ModelFuture<'_, Result<(), SafeFailure>> {
        Box::pin(async { Ok(()) })
    }
    fn bind(&self, invocation: &InlineInvocation) -> Result<RunBindings<'static>, SafeFailure> {
        Ok(RunBindings::new(
            invocation.child.clone(),
            ModelBinding::new(self.0.clone(), EgressPolicy::LocalOnly),
            Arc::new(|_, _| true),
            CancellationToken::new(),
        )
        .with_dependencies(())
        .with_thread_ordering(Arc::new(ThreadOrdering::new(
            invocation.child.history.thread_id.clone(),
            Arc::new(|_, _| true),
        ))))
    }
}

#[tokio::test]
async fn real_inline_calls_keep_separate_ids_for_identical_provider_labels() {
    let child = HarnessBuilder::<(), String>::new("child")
        .default_dependencies(|| ())
        .cost_policy(ModelCostPolicy::Disabled)
        .tool(Tool::standalone(
            ToolDeclaration::new("echo", json!({"type":"object"})),
            Ok::<Value, SafeFailure>,
            None,
            |_: Value, _| Box::pin(async { Ok(()) }),
            |()| Ok(vec![Content::Text("public echo".into())]),
        ))
        .build()
        .unwrap();
    let agent = HarnessBuilder::<(), String>::new("parent")
        .cost_policy(ModelCostPolicy::Disabled)
        .child(ChildEdge::new(
            "child",
            child.definition().clone(),
            CheckpointCompatibility {
                definition: "fixture".into(),
                output: "text".into(),
            },
            "child fixture",
        ))
        .build()
        .unwrap();
    let host = TestHost::new(Arc::new(ScriptedModel::from_steps([
        call("delegate", &json!({"name": "child", "task": "execute"})),
        text("parent result", &[80, 110]),
    ])))
    .with_execution(Arc::new(TestExecution::default()), false)
    .with_reporting(TestReporting::Both);
    let (bindings, _) = host.bindings();
    let mut observer = HarnessAguiStreamObserver::new(
        bindings.identity().history.thread_id.clone(),
        bindings.identity().run_id.clone(),
    );
    let mut stream = agent.stream(
        (),
        RunInput {
            key: InputKey {
                source: InputSource::new("test"),
                input_id: InputId::new("prompt"),
            },
            content: vec![Content::Text("run child".into())],
        },
        bindings.with_inline_host(Arc::new(Inline(Arc::new(ScriptedModel::from_steps([
            call("echo", &json!({})),
            text("child result", &[]),
        ]))))),
        RunOverrides::default(),
    );
    let mut events = Vec::new();
    let mut associations = Vec::new();
    while let Some(item) = stream.next().await {
        let batch = observer.observe(&item).unwrap_or_else(|err| match &item {
            HarnessRunEvent::Observation {
                header,
                observation,
            } => panic!("{err}: {header:?} {observation:?}"),
            HarnessRunEvent::Result(e) => panic!("{err}: {:?}", e.result.outcome.disposition()),
        });
        events.extend(batch.durable);
        associations.extend(batch.associations);
    }
    observer.finish().unwrap();
    assert_eq!(associations.len(), 2);
    assert_ne!(associations[0].source.run, associations[1].source.run);
    assert_ne!(associations[0].tool_call_id, associations[1].tool_call_id);
    for association in &associations {
        assert_eq!(
            observer.source_call(&association.tool_call_id),
            Some(&association.source)
        );
        assert_eq!(
            observer.projected_call(&association.source),
            Some(association.tool_call_id.as_str())
        );
    }
    assert_inline_lifecycle(&events);
}

fn assert_inline_lifecycle(events: &[Event]) {
    let types = events.iter().map(Event::kind).collect::<Vec<_>>();
    for expected in ["RUN_STARTED", "SUBAGENT_STARTED", "SUBAGENT_FINISHED"] {
        assert_eq!(types.iter().filter(|kind| **kind == expected).count(), 1);
    }
    assert!(
        matches!(events.last(), Some(Event::RunFinished { .. })),
        "{:?}",
        events.last()
    );
}

struct RejectFirst(AtomicBool);

impl AguiEventProcessor for RejectFirst {
    fn visible(&self, _: Entity<'_>, _: &Event) -> Result<bool, String> {
        if self.0.swap(false, Ordering::SeqCst) {
            Err("policy unavailable".into())
        } else {
            Ok(true)
        }
    }
}

fn observation(sequence: u64, observation: HarnessObservation) -> HarnessRunEvent<()> {
    HarnessRunEvent::Observation {
        header: EventHeader {
            thread_id: owlagent_core::ThreadId::new("thread"),
            run_id: owlagent_core::RunId::new("run"),
            sequence,
            occurred_at: time::OffsetDateTime::UNIX_EPOCH,
        },
        observation,
    }
}

#[test]
fn failed_projection_does_not_advance_sequence_or_allocate_an_id() {
    let mut observer = HarnessAguiStreamObserver::new(
        owlagent_core::ThreadId::new("thread"),
        owlagent_core::RunId::new("run"),
    )
    .with_processor(RejectFirst(AtomicBool::new(true)));
    observer
        .observe(&observation(1, HarnessObservation::RunStarted))
        .unwrap();
    let open = observation(
        2,
        HarnessObservation::ModelPartStarted {
            key: ModelPartKey {
                attempt: ModelAttemptId::new("attempt"),
                response: ResponseId::new("response"),
                part: 0,
            },
            kind: PublicPartKind::Text,
        },
    );
    assert!(observer.observe(&open).is_err());
    let batch = observer.observe(&open).unwrap();
    assert!(
        matches!(&batch.durable[..], [Event::TextMessageStart { message_id, .. }] if message_id == "3:run:message:1")
    );
    assert_eq!(batch.watermark, Some(2));
}

#[cfg(feature = "realtime")]
#[test]
fn final_realtime_transcript_replaces_accumulated_delta() {
    use owlagent_harness::realtime::LiveOutput;
    use owlagent_model::realtime::OutputPart;
    let mut observer = HarnessAguiStreamObserver::new(
        owlagent_core::ThreadId::new("thread"),
        owlagent_core::RunId::new("run"),
    );
    observer
        .observe(&observation(1, HarnessObservation::RunStarted))
        .unwrap();
    let part = OutputPart {
        response: ResponseId::new("response"),
        item_id: "speech".into(),
        content_index: 0,
    };
    let first = observer
        .observe(&observation(
            2,
            HarnessObservation::LiveOutput(LiveOutput::Transcript {
                part: part.clone(),
                text: "draft".into(),
            }),
        ))
        .unwrap();
    let second = observer
        .observe(&observation(
            3,
            HarnessObservation::LiveOutput(LiveOutput::TranscriptFinal {
                part,
                text: "corrected".into(),
            }),
        ))
        .unwrap();
    let [Event::Custom { value: first, .. }] = &first.durable[..] else {
        panic!("missing draft")
    };
    let [
        Event::Custom {
            name,
            value: second,
            ..
        },
    ] = &second.durable[..]
    else {
        panic!("missing final")
    };
    assert_eq!(name, "owlagent.realtime.transcript");
    assert_eq!(first["message_id"], second["message_id"]);
    assert_eq!(second["text"], "corrected");
    assert_eq!(second["final"], true);
}

#[cfg(feature = "acp")]
#[test]
fn acp_hidden_echo_is_omitted_and_stop_reason_is_preserved() {
    use owlagent_harness::subagents::acp::{Observation, ObservedSession, StopReason};
    use owlagent_stream_protocol::acp::AcpRunStream;
    let (mut acp, start) = AcpRunStream::start(
        "thread".into(),
        "run".into(),
        "session".into(),
        "incarnation".into(),
        4,
    );
    assert!(matches!(start, Event::RunStarted { .. }));
    let hidden = Observation {
        incarnation: "incarnation".into(),
        prompt_request: 4,
        session_id: "session".into(),
        session: ObservedSession::Root,
        update: json!({"sessionUpdate":"user_message_chunk","display":false}),
    };
    assert_eq!(acp.observe(&hidden).unwrap(), []);
    let terminal = acp.finish(StopReason::MaxTokens).unwrap();
    let wire = serde_json::to_value(terminal.last().unwrap()).unwrap();
    assert_eq!(
        wire.pointer("/metadata/owlagent.acp/stop_reason"),
        Some(&json!("max_tokens"))
    );
}

#[test]
fn oversized_browser_notice_does_not_become_durable_or_advance_watermark() {
    use owlagent_core::CallKey;
    use owlagent_harness::run::{BrowserHumanControlPhase, PublicCall, PublicCallRoute};
    use owlagent_stream_protocol::fragment::FRAME_BYTES;
    let mut observer = HarnessAguiStreamObserver::new(
        owlagent_core::ThreadId::new("thread"),
        owlagent_core::RunId::new("run"),
    );
    observer
        .observe(&observation(1, HarnessObservation::RunStarted))
        .unwrap();
    let response = ResponseId::new("response");
    let call = CallKey {
        response_id: response.clone(),
        ordinal: 0,
    };
    observer
        .observe(&observation(
            2,
            HarnessObservation::CallsAccepted {
                response,
                calls: vec![PublicCall {
                    key: call.clone(),
                    name: "browser_act".into(),
                    route: PublicCallRoute::Harness,
                    arguments: None,
                }],
            },
        ))
        .unwrap();
    let notice = |sequence, browser_key| {
        observation(
            sequence,
            HarnessObservation::BrowserHumanControl {
                browser_key,
                call: call.clone(),
                phase: BrowserHumanControlPhase::Waiting,
            },
        )
    };
    let oversized = observer
        .observe(&notice(3, "x".repeat(FRAME_BYTES)))
        .unwrap();
    assert!(oversized.transient.is_empty() && oversized.durable.is_empty());
    assert_eq!(oversized.watermark, None);
    let small = observer.observe(&notice(4, "small".into())).unwrap();
    assert_eq!(small.transient.len(), 1);
    assert_eq!(small.durable, []);
    assert_eq!(small.watermark, None);
}

#[test]
fn real_orphan_part_end_still_fails_without_advancing_source() {
    let mut observer = HarnessAguiStreamObserver::new(
        owlagent_core::ThreadId::new("thread"),
        owlagent_core::RunId::new("run"),
    );
    observer
        .observe(&observation(1, HarnessObservation::RunStarted))
        .unwrap();
    let key = ModelPartKey {
        attempt: ModelAttemptId::new("attempt"),
        response: ResponseId::new("response"),
        part: 0,
    };
    assert!(
        observer
            .observe(&observation(
                2,
                HarnessObservation::ModelPartFinished { key: key.clone() }
            ))
            .is_err()
    );
    observer
        .observe(&observation(
            2,
            HarnessObservation::ModelPartStarted {
                key: key.clone(),
                kind: PublicPartKind::Text,
            },
        ))
        .unwrap();
    observer
        .observe(&observation(
            3,
            HarnessObservation::ModelPartFinished { key },
        ))
        .unwrap();
}

#[cfg(feature = "realtime")]
#[test]
fn non_prefix_realtime_final_is_atomically_rejected() {
    use owlagent_harness::realtime::LiveOutput;
    use owlagent_model::realtime::OutputPart;
    let mut observer = HarnessAguiStreamObserver::new(
        owlagent_core::ThreadId::new("thread"),
        owlagent_core::RunId::new("run"),
    );
    observer
        .observe(&observation(1, HarnessObservation::RunStarted))
        .unwrap();
    let part = OutputPart {
        response: ResponseId::new("response"),
        item_id: "text".into(),
        content_index: 0,
    };
    let first = observer
        .observe(&observation(
            2,
            HarnessObservation::LiveOutput(LiveOutput::Text {
                part: part.clone(),
                text: "cat".into(),
            }),
        ))
        .unwrap();
    let final_text = |text: &str| {
        observation(
            3,
            HarnessObservation::LiveOutput(LiveOutput::TextFinal {
                part: part.clone(),
                text: text.into(),
            }),
        )
    };
    assert!(observer.observe(&final_text("car")).is_err());
    let second = observer.observe(&final_text("catch")).unwrap();
    assert_eq!(second.watermark, Some(3));
    assert!(
        matches!(&first.durable[..], [Event::TextMessageStart { message_id: start, .. }, Event::TextMessageContent { delta, .. }] if start == "3:run:message:1" && delta == "cat")
    );
    assert!(
        matches!(&second.durable[..], [Event::TextMessageContent { delta, .. }, Event::TextMessageEnd { message_id: end, .. }] if end == "3:run:message:1" && delta == "ch")
    );
}
